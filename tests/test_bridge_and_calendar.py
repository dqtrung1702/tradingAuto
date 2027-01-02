from __future__ import annotations

from datetime import datetime, timezone
import json
from pathlib import Path
import tempfile
import unittest

from fastapi import FastAPI
from fastapi.testclient import TestClient

from app import liquidity_context as lc
from app.bridge_api import router as bridge_router
from app.paper_store import PaperStore
from app.plan_api import router as plan_router
from app.econ_calendar import transform_raw_calendar_events
from tests.flow_test_support import create_isolated_experimental_flow_manager


class BridgeAndCalendarTests(unittest.TestCase):
    def test_economic_calendar_transforms_high_impact_and_holidays(self) -> None:
        now = datetime(2026, 11, 28, 8, 0, tzinfo=timezone.utc)  # Thứ Bảy -> tự mở rộng 60h
        raw = [
            {
                "title": "BOJ Gov Ueda Speaks",
                "country": "JPY",
                "date": "2026-11-30T01:05:00+00:00",
                "impact": "High",
            },
            {
                "title": "ISM Manufacturing PMI",
                "country": "USD",
                "date": "2026-11-30T15:00:00+00:00",
                "impact": "High",
            },
            {
                "title": "Bank Holiday",
                "country": "GBP",
                "date": "2026-11-30T00:00:00+00:00",
                "impact": "Holiday",
            },
            {
                "title": "Low Impact Housing",
                "country": "USD",
                "date": "2026-11-30T14:00:00+00:00",
                "impact": "Low",
            },
        ]
        res = transform_raw_calendar_events(raw, now_utc=now)
        self.assertEqual(len(res["news_blackout_windows"]), 2)
        self.assertEqual(len(res["thin_liquidity_windows"]), 1)
        # Ueda speech nên có cửa sổ mở rộng +45 phút (00:45 -> 01:50 UTC)
        ueda = res["news_blackout_windows"][0]
        self.assertEqual(ueda["currencies"], ["JPY"])
        self.assertIn("00:45:00", ueda["start_utc"])
        self.assertIn("01:50:00", ueda["end_utc"])

    def test_bridge_status_and_param_push_on_loopback(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            db_path = Path(tmp) / "test.sqlite3"
            store = PaperStore(db_path)
            store.initialize()

            test_app = FastAPI()
            test_app.state.paper_store = store
            test_app.include_router(bridge_router)
            client = TestClient(test_app)

            r_status = client.get("/api/bridge/status")
            self.assertEqual(r_status.status_code, 200)
            body = r_status.json()
            self.assertEqual(body["app"], "RadarTrading Core")
            self.assertIn("XAUUSDc", body["active_symbols"])

            r_upd = client.post(
                "/api/bridge/smc-params",
                json={"symbol": "XAUUSDc", "displacement_mult": 1.05, "max_penetration_atr": 0.75, "log_cooldown": False},
            )
            self.assertEqual(r_upd.status_code, 200)
            self.assertEqual(r_upd.json()["new"]["displacement_mult"], 1.05)
            self.assertEqual(r_upd.json()["new"]["max_penetration_atr"], 0.75)

    def test_plan_api_crud_and_index_template_injection(self) -> None:
        from app.main import load_index_html, load_support_html, load_xau_dashboard_html

        html = load_support_html()
        self.assertEqual(html, load_index_html())
        self.assertIn('id="tab-plan"', html)
        self.assertIn('id="screen-plan"', html)
        self.assertIn('id="tab-analysis"', html)
        self.assertIn('id="screen-analysis"', html)
        self.assertIn('id="toggleFibBtn"', html)
        self.assertIn('id="toggleZonesBtn"', html)
        self.assertIn('id="toggleTrendlineBtn"', html)
        self.assertIn('id="analysisTrendLegend"', html)
        for removed_id in ('id="tab-trading"', 'id="tab-luong2"', 'id="tab-experimental"', 'id="tab-pools"'):
            self.assertNotIn(removed_id, html)

        dash_html = load_xau_dashboard_html()
        self.assertIn('href="/support"', dash_html)
        self.assertNotIn('href="/classic"', dash_html)

        with tempfile.TemporaryDirectory() as tmp:
            old_map_path = lc.DEFAULT_MAP_PATH
            try:
                lc.DEFAULT_MAP_PATH = Path(tmp) / "daily_liquidity_map.json"
                lc.reset_liquidity_map_cache()
                lc.DEFAULT_MAP_PATH.write_text(
                    json.dumps({
                        "schema_version": 1,
                        "symbols": {
                            "XAUUSDc": {
                                "key_levels": [
                                    {"kind": "pdh", "side": "sell", "price": 3660.0, "base_score": 3.0, "label": "PDH (3660)"}
                                ],
                                "avoid_zones": [],
                            }
                        },
                    }),
                    encoding="utf-8",
                )

                test_app = FastAPI()
                test_app.include_router(plan_router)
                client = TestClient(test_app)

                # 1. Thêm mốc thủ công 📌
                r_add = client.post(
                    "/api/plan/key-level",
                    json={
                        "symbol": "XAUUSDc",
                        "kind": "custom_key",
                        "side": "sell",
                        "price": 3710.5,
                        "base_score": 3.7,
                        "label": "📌 Đỉnh Vàng Tâm Lý",
                    },
                )
                self.assertEqual(r_add.status_code, 200)
                kls = r_add.json()["symbol_plan"]["key_levels"]
                self.assertEqual(len(kls), 2)
                self.assertTrue(kls[0]["manual"])
                self.assertEqual(kls[0]["price"], 3710.5)

                # 2. Tạm tắt mốc vừa thêm
                r_tog = client.post("/api/plan/key-level/toggle", json={"symbol": "XAUUSDc", "index": 0})
                self.assertEqual(r_tog.status_code, 200)
                self.assertFalse(r_tog.json()["symbol_plan"]["key_levels"][0]["enabled"])

                # 3. Xóa mốc tự động PDH (index=1) -> phải lưu vào hidden_auto_keys
                r_del = client.post("/api/plan/key-level/delete", json={"symbol": "XAUUSDc", "index": 1})
                self.assertEqual(r_del.status_code, 200)
                self.assertEqual(r_del.json()["hidden_count"], 1)

                # 4. Thêm Avoid Zone & Khóa Tin Đỏ nhanh 60 phút
                r_az = client.post(
                    "/api/plan/avoid-zone",
                    json={"symbol": "XAUUSDc", "lower": 3640.0, "upper": 3650.0, "min_pool_score": 3.6, "reason": "Sideway"},
                )
                self.assertEqual(r_az.status_code, 200)
                self.assertEqual(len(r_az.json()["symbol_plan"]["avoid_zones"]), 1)

                r_news = client.post(
                    "/api/plan/news-blackout?symbol=XAUUSDc",
                    json={"title": "Khóa FOMC Thủ Công", "currencies": ["USD", "XAU"], "duration_minutes": 60},
                )
                self.assertEqual(r_news.status_code, 200)
                wins = r_news.json()["news_blackout_windows"]
                self.assertEqual(len(wins), 1)
                self.assertTrue(wins[0]["active_now"])
                self.assertIsNotNone(lc.check_news_blackout("XAUUSDc", map_path=lc.DEFAULT_MAP_PATH))
            finally:
                lc.DEFAULT_MAP_PATH = old_map_path
                lc.reset_liquidity_map_cache()

    def test_remote_mutations_require_api_key_but_loopback_and_reads_pass(self) -> None:
        from types import SimpleNamespace
        from unittest.mock import patch

        from app.main import app as main_app

        remote = TestClient(main_app, client=("203.0.113.9", 50000), raise_server_exceptions=False)
        tailnet = TestClient(main_app, client=("100.101.60.111", 50000), raise_server_exceptions=False)
        local = TestClient(main_app, raise_server_exceptions=False)
        url = "/api/paper/auto/control"
        body = {"symbol": "XAUUSDc", "action": "pause"}

        with patch("app.main.get_settings", return_value=SimpleNamespace(api_key="k-secret")):
            # IP ngoài, không key / sai key -> 403
            self.assertEqual(remote.post(url, json=body).status_code, 403)
            self.assertEqual(remote.post(url, json=body, headers={"X-Radar-Key": "sai"}).status_code, 403)
            # IP ngoài, đúng key -> qua middleware (kết quả handler khác 403)
            self.assertNotEqual(remote.post(url, json=body, headers={"X-Radar-Key": "k-secret"}).status_code, 403)
            # Loopback & thiết bị nội bộ Tailnet (100.64.0.0/10) được phép điều khiển từ UI điện thoại
            self.assertNotEqual(local.post(url, json=body).status_code, 403)
            self.assertNotEqual(tailnet.post(url, json=body).status_code, 403)
            # Nhưng nếu đi qua Tailscale Funnel công cộng -> luôn bị chặn cứng 403
            self.assertEqual(
                tailnet.post(url, json=body, headers={"Tailscale-Funnel-Request": "?1"}).status_code,
                403,
            )
            # Bridge có cơ chế riêng (không bị middleware chặn trước)
            self.assertNotEqual(remote.post("/api/bridge/smc-params", json={"symbol": "XAUUSDc"}).status_code, 0)

        # Không cấu hình API_KEY -> IP ngoài bị chặn hoàn toàn với API thay đổi trạng thái
        with patch("app.main.get_settings", return_value=SimpleNamespace(api_key=None)):
            self.assertEqual(remote.post(url, json=body, headers={"X-Radar-Key": "k-secret"}).status_code, 403)

    def test_bridge_status_separates_live_ready_from_per_flow_paper_mode(self) -> None:
        from types import SimpleNamespace
        from unittest.mock import MagicMock

        with tempfile.TemporaryDirectory() as tmp:
            db_path = Path(tmp) / "test.sqlite3"
            store = PaperStore(db_path)
            store.initialize()

            eng = MagicMock()
            eng._is_forex_l2_only_symbol.return_value = False
            eng._l1_mode_info.return_value = {"effective_mode": "PAPER"}
            eng._l2_mode_info.return_value = {"effective_mode": "PAPER"}
            auto_mgr = SimpleNamespace(
                active_symbols=["XAUUSDc"],
                engines={"XAUUSDc": eng},
            )
            exp_mgr = MagicMock()
            exp_mgr.status_all.return_value = {
                "flows": [{"symbol": "XAUUSDc", "flow_id": "L4", "effective_mode": "PAPER"}]
            }

            test_app = FastAPI()
            test_app.state.paper_store = store
            test_app.state.smc_auto_engine = auto_mgr
            test_app.state.experimental_flows = exp_mgr
            test_app.state.live_ready = True  # MT5 sẵn sàng nhưng mọi luồng đang Paper!
            test_app.include_router(bridge_router)
            client = TestClient(test_app)

            res = client.get("/api/bridge/status")
            self.assertEqual(res.status_code, 200)
            body = res.json()
            self.assertTrue(body["live_ready"])
            self.assertEqual(body["trading_mode"], "per_flow")
            self.assertEqual(body["effective_trading_mode"], "paper")
            self.assertEqual(body["flow_mode_counts"]["LIVE"], 0)
            self.assertEqual(body["flow_mode_counts"]["PAPER"], 3)

    def test_support_route_classic_redirect_and_snapshot_symbol(self) -> None:
        from unittest.mock import patch
        import app.main as main_mod

        client = TestClient(main_mod.app)
        r_support = client.get("/support")
        self.assertEqual(r_support.status_code, 200)
        self.assertIn('id="toggleTrendlineBtn"', r_support.text)

        r_classic = client.get("/classic", follow_redirects=False)
        self.assertEqual(r_classic.status_code, 307)
        self.assertEqual(r_classic.headers.get("location"), "/support")

        with patch.object(main_mod, "_snapshot_dict_from_store", return_value={"symbol": "BTCUSDc"}) as mock_snap:
            r_snap = client.get("/api/snapshot?symbol=BTCUSDc")
            self.assertEqual(r_snap.status_code, 200)
            self.assertEqual(r_snap.json()["symbol"], "BTCUSDc")
            mock_snap.assert_called_once()
            self.assertEqual(mock_snap.call_args.args[1], "BTCUSDc")

    def test_flow_config_merge_precedence_parity_between_readonly_audit_bridge_and_runtime(self) -> None:
        from dataclasses import asdict
        import sqlite3
        from types import SimpleNamespace
        from unittest.mock import MagicMock

        from app.experimental_flows import (
            DEFAULT_EXPERIMENTAL_FLOWS,
            ExperimentalFlowManager,
            _merge_flow_config,
        )
        from app.routine_state import discover_peer_flows_readonly

        def _make_runtime_views(root_path: Path, main_db_path: Path) -> tuple[dict[str, dict], dict[str, str]]:
            cfg_dir = root_path / "configs"
            store = PaperStore(main_db_path)
            store.initialize()
            md = MagicMock()
            md.connected = False
            md.get_latest_quote.return_value = None
            settings = SimpleNamespace(
                parquet_dir=str(root_path / "data" / "parquet"),
                ohlcv_dir=str(root_path / "data" / "ohlcv"),
                paper_db_path=str(main_db_path),
                trading_mode="paper",
            )
            mgr = create_isolated_experimental_flow_manager(
                root_path,
                ExperimentalFlowManager,
                md,
                settings,
                config_path=cfg_dir / "flows_seed.json",
                btc_config_path=cfg_dir / "flows_seed.json",
                extra_config_path=cfg_dir / "extra_flows_config.json",
                config_store=store,
                live_executor=MagicMock(),
                journal_path=root_path / "data" / "journal.jsonl",
            )
            rt_specs: dict[str, dict] = {}
            rt_modes: dict[str, str] = {}
            for fid, runner in mgr.runners.items():
                c = runner.config
                db_raw = Path(str(c.db_path))
                paper_db = db_raw if db_raw.is_absolute() else (root_path / db_raw)
                mode = "OFF" if not c.enabled else ("LIVE" if c.live_mode else "PAPER")
                rt_specs[fid] = {
                    "symbol": c.symbol,
                    "role": f"{c.poi_kind} ({c.trigger_tf}/{c.setup_tf}/{c.macro_tf})",
                    "configured_mode": mode,
                    "paper_db_path": paper_db.resolve(),
                }
                rt_modes[f"{c.symbol}:{fid}"] = mode
            return rt_specs, rt_modes

        def _count_db_flow_rows(db_file: Path) -> int:
            conn = sqlite3.connect(str(db_file))
            try:
                cur = conn.execute("SELECT COUNT(*) FROM experimental_flow_configs")
                return int(cur.fetchone()[0])
            finally:
                conn.close()

        expected_exp_ids = {b.flow_id for b in DEFAULT_EXPERIMENTAL_FLOWS}

        # 1) Case A: Full DB (DB đã có đủ 9 flow; JSON legacy có giá trị xung đột nhưng DB phải thắng tuyệt đối)
        with tempfile.TemporaryDirectory() as tmp_full:
            root_a = Path(tmp_full)
            (root_a / "configs").mkdir(parents=True, exist_ok=True)
            (root_a / "data").mkdir(parents=True, exist_ok=True)
            db_a = root_a / "data" / "paper_trading.sqlite3"
            store_a = PaperStore(db_a)
            store_a.initialize()

            full_payload = {}
            for b in DEFAULT_EXPERIMENTAL_FLOWS:
                ov = {"db_path": str(root_a / "data" / f"exp_{b.flow_id.lower()}.sqlite3")}
                if b.flow_id == "X6":
                    ov.update({"live_mode": False, "trigger_tf": "5min"})
                full_payload[b.flow_id] = asdict(_merge_flow_config(b, ov))
            store_a.save_all_experimental_flow_configs(full_payload)

            (root_a / "configs" / "flows_seed.json").write_text(
                json.dumps({"X6": {"live_mode": True, "trigger_tf": "15min"}}),
                encoding="utf-8",
            )

            ro_flows_a = {
                pf["flow_id"]: {
                    "symbol": pf["symbol"],
                    "role": pf["role"],
                    "configured_mode": pf["configured_mode"],
                    "paper_db_path": Path(pf["paper_db_path"]).resolve(),
                }
                for pf in discover_peer_flows_readonly(root_dir=root_a, live_db_path=db_a)
                if pf["flow_id"] in expected_exp_ids
            }
            self.assertEqual(_count_db_flow_rows(db_a), len(expected_exp_ids))

            app_a = FastAPI()
            app_a.state.paper_store = store_a
            app_a.state.root_dir = root_a
            app_a.state.live_ready = True
            app_a.include_router(bridge_router)
            bridge_modes_a = TestClient(app_a).get("/api/bridge/status").json()["flows_effective_mode"]

            rt_specs_a, rt_modes_a = _make_runtime_views(root_a, db_a)
            self.assertEqual(ro_flows_a, rt_specs_a)
            for fk, m in rt_modes_a.items():
                self.assertEqual(bridge_modes_a[fk], m)
            self.assertEqual(ro_flows_a["X6"]["configured_mode"], "PAPER")
            self.assertIn("5min/", ro_flows_a["X6"]["role"])

        with tempfile.TemporaryDirectory() as tmp_partial_json:
            root_b = Path(tmp_partial_json)
            (root_b / "configs").mkdir(parents=True, exist_ok=True)
            (root_b / "data").mkdir(parents=True, exist_ok=True)
            db_b = root_b / "data" / "paper_trading.sqlite3"
            store_b = PaperStore(db_b)
            store_b.initialize()

            b2_base = next(b for b in DEFAULT_EXPERIMENTAL_FLOWS if b.flow_id == "B2")
            store_b.save_experimental_flow_config(
                "B2",
                asdict(
                    _merge_flow_config(
                        b2_base,
                        {
                            "live_mode": False,
                            "trigger_tf": "5min",
                            "db_path": str(root_b / "data" / "custom_b2.sqlite3"),
                        },
                    )
                ),
            )
            self.assertEqual(_count_db_flow_rows(db_b), 1)

            (root_b / "configs" / "flows_seed.json").write_text(
                json.dumps(
                    {
                        "X6": {
                            "live_mode": False,
                            "trigger_tf": "5min",
                            "setup_tf": "30min",
                            "macro_tf": "4h",
                            "db_path": str(root_b / "data" / "json_x6.sqlite3"),
                        },
                        **{
                            b.flow_id: {"db_path": str(root_b / "data" / f"seed_{b.flow_id.lower()}.sqlite3")}
                            for b in DEFAULT_EXPERIMENTAL_FLOWS
                            if b.symbol == "XAUUSDc" and b.flow_id != "X6"
                        },
                        "B2": {"live_mode": True, "trigger_tf": "15min"},
                        "B5": {"enabled": False, "db_path": str(root_b / "data" / "json_b5.sqlite3")},
                        **{
                            b.flow_id: {"db_path": str(root_b / "data" / f"seed_{b.flow_id.lower()}.sqlite3")}
                            for b in DEFAULT_EXPERIMENTAL_FLOWS
                            if b.symbol == "BTCUSDc" and b.flow_id not in ("B2", "B5")
                        },
                    }
                ),
                encoding="utf-8",
            )
            (root_b / "configs" / "extra_flows_config.json").write_text(
                json.dumps(
                    {
                        "T1": {"live_mode": True, "trigger_tf": "5min", "db_path": str(root_b / "data" / "json_t1.sqlite3")},
                        **{
                            b.flow_id: {"db_path": str(root_b / "data" / f"seed_{b.flow_id.lower()}.sqlite3")}
                            for b in DEFAULT_EXPERIMENTAL_FLOWS
                            if b.symbol not in ("XAUUSDc", "BTCUSDc") and b.flow_id != "T1"
                        },
                    }
                ),
                encoding="utf-8",
            )

            ro_flows_b = {
                pf["flow_id"]: {
                    "symbol": pf["symbol"],
                    "role": pf["role"],
                    "configured_mode": pf["configured_mode"],
                    "paper_db_path": Path(pf["paper_db_path"]).resolve(),
                }
                for pf in discover_peer_flows_readonly(root_dir=root_b, live_db_path=db_b)
                if pf["flow_id"] in expected_exp_ids
            }
            self.assertEqual(_count_db_flow_rows(db_b), 1)

            app_b = FastAPI()
            app_b.state.paper_store = store_b
            app_b.state.root_dir = root_b
            app_b.state.live_ready = True
            app_b.include_router(bridge_router)
            bridge_modes_b = TestClient(app_b).get("/api/bridge/status").json()["flows_effective_mode"]
            self.assertEqual(_count_db_flow_rows(db_b), 1)

            rt_specs_b, rt_modes_b = _make_runtime_views(root_b, db_b)
            self.assertEqual(ro_flows_b, rt_specs_b)
            for fk, m in rt_modes_b.items():
                self.assertEqual(bridge_modes_b[fk], m)
            self.assertEqual(ro_flows_b["B2"]["configured_mode"], "PAPER")
            self.assertEqual(ro_flows_b["X6"]["role"], "sfp_sweep (5min/30min/4h)")
            self.assertEqual(ro_flows_b["B5"]["configured_mode"], "OFF")
            self.assertEqual(ro_flows_b["T1"]["configured_mode"], "LIVE")

        with tempfile.TemporaryDirectory() as tmp_partial_no_json:
            root_c = Path(tmp_partial_no_json)
            (root_c / "data").mkdir(parents=True, exist_ok=True)
            db_c = root_c / "data" / "paper_trading.sqlite3"
            store_c = PaperStore(db_c)
            store_c.initialize()

            b2_base = next(b for b in DEFAULT_EXPERIMENTAL_FLOWS if b.flow_id == "B2")
            store_c.save_experimental_flow_config(
                "B2",
                asdict(_merge_flow_config(b2_base, {"enabled": False, "db_path": str(root_c / "data" / "c_b2.sqlite3")})),
            )

            ro_flows_c = {
                pf["flow_id"]: {
                    "symbol": pf["symbol"],
                    "role": pf["role"],
                    "configured_mode": pf["configured_mode"],
                    "paper_db_path": Path(pf["paper_db_path"]).resolve(),
                }
                for pf in discover_peer_flows_readonly(root_dir=root_c, live_db_path=db_c)
                if pf["flow_id"] in expected_exp_ids
            }
            self.assertEqual(_count_db_flow_rows(db_c), 1)

            app_c = FastAPI()
            app_c.state.paper_store = store_c
            app_c.state.root_dir = root_c
            app_c.state.live_ready = True
            app_c.include_router(bridge_router)
            bridge_modes_c = TestClient(app_c).get("/api/bridge/status").json()["flows_effective_mode"]
            self.assertEqual(_count_db_flow_rows(db_c), 1)

            rt_specs_c, rt_modes_c = _make_runtime_views(root_c, db_c)
            self.assertEqual(ro_flows_c, rt_specs_c)
            for fk, m in rt_modes_c.items():
                self.assertEqual(bridge_modes_c[fk], m)
            self.assertEqual(ro_flows_c["B2"]["configured_mode"], "OFF")

    def test_is_test_runtime_detection_and_env_overrides(self) -> None:
        import app.main as main_mod

        prod_argv = [r"C:\proj\.venv\Scripts\uvicorn\__main__.py", "app.main:app"]
        prod_mods = {"numpy._pytesttester": object(), "fastapi": object()}
        self.assertFalse(main_mod._is_test_runtime(argv=prod_argv, modules=prod_mods, environ={}))
        self.assertTrue(main_mod._is_test_runtime(argv=prod_argv, modules={"unittest": object()}, environ={}))
        self.assertTrue(main_mod._is_test_runtime(argv=prod_argv, modules={"pytest": object()}, environ={}))
        self.assertTrue(
            main_mod._is_test_runtime(
                argv=prod_argv,
                modules=prod_mods,
                environ={"PYTEST_CURRENT_TEST": "tests/test_x.py::test_a"},
            )
        )
        self.assertTrue(
            main_mod._is_test_runtime(
                argv=["python", "tests/test_bridge_and_calendar.py"],
                modules=prod_mods,
                environ={},
            )
        )
        self.assertTrue(
            main_mod._is_test_runtime(
                argv=[r"C:\Python311\Lib\unittest\__main__.py", "discover"],
                modules=prod_mods,
                environ={},
            )
        )
        self.assertTrue(
            main_mod._is_test_runtime(
                argv=prod_argv,
                modules=prod_mods,
                environ={"RADAR_DISABLE_FILE_LOG": "1"},
            )
        )
        self.assertFalse(
            main_mod._is_test_runtime(
                argv=prod_argv,
                modules={"unittest": object()},
                environ={"RADAR_DISABLE_FILE_LOG": "0"},
            )
        )

    def test_setup_logging_isolates_unittest_from_prod_app_log_and_deduplicates_handlers(self) -> None:
        import logging
        import os
        import app.main as main_mod

        prod_abs = os.path.abspath("logs/app.log")
        root_prod_handlers = [
            h
            for h in logging.getLogger().handlers
            if isinstance(h, logging.FileHandler)
            and os.path.abspath(getattr(h, "baseFilename", "")) == prod_abs
        ]
        self.assertEqual(root_prod_handlers, [])

        with tempfile.TemporaryDirectory() as tmp_dir:
            tmp_path = Path(tmp_dir)
            custom_log = tmp_path / "nested" / "custom_app.log"
            isolated_logger = logging.Logger("radar_test_logging_isolated")
            try:
                main_mod._setup_logging(root_logger=isolated_logger, is_test=True)
                file_handlers_test = [h for h in isolated_logger.handlers if isinstance(h, logging.FileHandler)]
                stream_handlers_test = [
                    h
                    for h in isolated_logger.handlers
                    if isinstance(h, logging.StreamHandler) and not isinstance(h, logging.FileHandler)
                ]
                self.assertEqual(file_handlers_test, [])
                self.assertEqual(len(stream_handlers_test), 1)

                isolated_prod_logger = logging.Logger("radar_prod_logging_isolated")
                try:
                    main_mod._setup_logging(
                        log_file=str(custom_log),
                        root_logger=isolated_prod_logger,
                        is_test=False,
                    )
                    main_mod._setup_logging(
                        log_file=str(custom_log),
                        root_logger=isolated_prod_logger,
                        is_test=False,
                    )
                    f_handlers = [h for h in isolated_prod_logger.handlers if isinstance(h, logging.FileHandler)]
                    s_handlers = [
                        h
                        for h in isolated_prod_logger.handlers
                        if isinstance(h, logging.StreamHandler) and not isinstance(h, logging.FileHandler)
                    ]
                    self.assertEqual(len(f_handlers), 1)
                    self.assertEqual(len(s_handlers), 1)
                    isolated_prod_logger.info("Kiểm tra ghi UTF-8 thành công")
                    for h in f_handlers:
                        h.flush()
                    self.assertIn("Kiểm tra ghi UTF-8 thành công", custom_log.read_text(encoding="utf-8"))
                finally:
                    for h in list(isolated_prod_logger.handlers):
                        isolated_prod_logger.removeHandler(h)
                        h.close()
            finally:
                for h in list(isolated_logger.handlers):
                    isolated_logger.removeHandler(h)
                    h.close()

    def test_htf_ohlcv_sync_cycle_imports_and_hourly_heartbeat_throttling(self) -> None:
        from types import SimpleNamespace
        from unittest.mock import MagicMock, patch
        import pandas as pd
        import app.main as main_mod

        self.assertTrue(hasattr(main_mod, "datetime"))
        self.assertTrue(hasattr(main_mod, "timezone"))
        self.assertTrue(hasattr(main_mod, "pd"))

        fake_df = pd.DataFrame(
            [{"datetime": pd.Timestamp("2026-12-17T11:00:00Z"), "open": 1.0, "high": 2.0, "low": 0.5, "close": 1.5}]
        )
        store_mock = MagicMock()
        store_mock.latest_datetime.return_value = pd.Timestamp("2026-12-17T10:00:00Z")

        def fake_fetch(sym: str, tf: str, count: int = 10) -> pd.DataFrame:
            if sym == "BADSYMc":
                raise RuntimeError("feed transient error")
            return fake_df

        profile_fn = lambda _sym: SimpleNamespace(required_tf_counts=lambda: {"1h": 50})
        tf_secs = {"1h": 3600}
        rebuild_calls: list[dict[str, object]] = []
        map_state_holder = {"updated_at": "2026-12-17T11:00:05+00:00"}

        def fake_load_map() -> dict[str, object]:
            return dict(map_state_holder)

        def fake_rebuild(market_data_obj: object, **kwargs: object) -> dict[str, object]:
            rebuild_calls.append(dict(kwargs))
            if len(rebuild_calls) == 1:
                map_state_holder["updated_at"] = "2026-12-17T12:00:06+00:00"
            return dict(map_state_holder)

        t_1200 = datetime(2026, 12, 17, 12, 0, 5, tzinfo=timezone.utc)
        t_1215 = datetime(2026, 12, 17, 12, 15, 5, tzinfo=timezone.utc)
        t_1305 = datetime(2026, 12, 17, 13, 0, 5, tzinfo=timezone.utc)
        prev_epoch = int(datetime(2026, 12, 17, 11, 0, 5, tzinfo=timezone.utc).timestamp()) // 3600

        with self.assertLogs("app.main", level="INFO") as cm1:
            reb1, hb1 = main_mod._run_htf_ohlcv_sync_cycle(
                now_dt=t_1200,
                syms_to_sync=("XAUUSDc", "BADSYMc", "BTCUSDc"),
                tf_secs=tf_secs,
                ohlcv_store=store_mock,
                fetch_fn=fake_fetch,
                market_data=object(),
                is_live_mt5=True,
                is_prod_map_target=True,
                last_rebuilt_hour_epoch=prev_epoch,
                last_heartbeat_hour_epoch=None,
                get_plan_profile_fn=profile_fn,
                rebuild_plan_fn=fake_rebuild,
                load_map_fn=fake_load_map,
            )
        self.assertEqual(len(rebuild_calls), 1)
        self.assertEqual(rebuild_calls[0]["notify_source"], "Tự động chốt Phiên (Runtime 1H)")
        self.assertEqual(len(cm1.output), 1)
        self.assertIn("[HEARTBEAT 1H]", cm1.output[0])
        self.assertIn("2/3 mã", cm1.output[0])
        self.assertIn("2026-12-17 12:00 UTC", cm1.output[0])
        self.assertIn("map_plan=updated", cm1.output[0])

        with patch.object(main_mod.logger, "info") as info_spy:
            reb2, hb2 = main_mod._run_htf_ohlcv_sync_cycle(
                now_dt=t_1215,
                syms_to_sync=("XAUUSDc", "BTCUSDc"),
                tf_secs=tf_secs,
                ohlcv_store=store_mock,
                fetch_fn=fake_fetch,
                market_data=object(),
                is_live_mt5=True,
                is_prod_map_target=True,
                last_rebuilt_hour_epoch=reb1,
                last_heartbeat_hour_epoch=hb1,
                get_plan_profile_fn=profile_fn,
                rebuild_plan_fn=fake_rebuild,
                load_map_fn=fake_load_map,
            )
            info_spy.assert_not_called()
        self.assertEqual(len(rebuild_calls), 1)
        self.assertEqual((reb2, hb2), (reb1, hb1))

        with self.assertLogs("app.main", level="INFO") as cm3:
            reb3, hb3 = main_mod._run_htf_ohlcv_sync_cycle(
                now_dt=t_1305,
                syms_to_sync=("XAUUSDc", "BTCUSDc"),
                tf_secs=tf_secs,
                ohlcv_store=store_mock,
                fetch_fn=fake_fetch,
                market_data=object(),
                is_live_mt5=True,
                is_prod_map_target=True,
                last_rebuilt_hour_epoch=reb2,
                last_heartbeat_hour_epoch=hb2,
                get_plan_profile_fn=profile_fn,
                rebuild_plan_fn=fake_rebuild,
                load_map_fn=fake_load_map,
            )
        self.assertEqual(len(rebuild_calls), 2)
        self.assertIsNone(rebuild_calls[1]["notify_source"])
        self.assertEqual(len(cm3.output), 1)
        self.assertIn("2/2 mã", cm3.output[0])
        self.assertIn("2026-12-17 13:00 UTC", cm3.output[0])
        self.assertIn("map_plan=unchanged", cm3.output[0])
        self.assertNotEqual(hb3, hb2)
        self.assertEqual(reb3, hb3)

    def test_add_news_blackout_preserves_explicit_timezone_offset(self) -> None:
        import tempfile
        from pathlib import Path
        from unittest.mock import patch
        from app import liquidity_context, map_plan_archive, plan_api

        with tempfile.TemporaryDirectory() as tmp:
            map_path = Path(tmp) / "daily_liquidity_map.json"
            map_path.write_text('{"schema_version": 1, "symbols": {}, "news_blackout_windows": []}', encoding="utf-8")
            with (
                patch.object(liquidity_context, "DEFAULT_MAP_PATH", map_path),
                patch.object(plan_api, "_REAL_MAP_PATH", map_path.resolve()),
                patch.object(map_plan_archive, "DEFAULT_ARCHIVE_DIR", Path(tmp) / "map_plan_history"),
                patch.object(plan_api, "notify_liquidity_map_updated"),
            ):
                req = plan_api.AddNewsBlackoutRequest(
                    title="FOMC",
                    currencies=["USD"],
                    start_vn="2026-12-21T19:00:00+00:00",
                    end_vn="2026-12-21T20:00:00+00:00",
                )
                plan_api.add_news_blackout(req, symbol="XAUUSDc")
                saved = liquidity_context.load_liquidity_map(force=True)
            wins = saved["news_blackout_windows"]
            self.assertEqual(len(wins), 1)
            self.assertEqual(wins[0]["start_utc"], "2026-12-21T19:00:00+00:00")
            self.assertEqual(wins[0]["end_utc"], "2026-12-21T20:00:00+00:00")

    def test_bridge_rejects_proxied_request_when_bridge_api_key_unset(self) -> None:
        from types import SimpleNamespace
        from unittest.mock import patch

        with tempfile.TemporaryDirectory() as tmp:
            db_path = Path(tmp) / "test.sqlite3"
            store = PaperStore(db_path)
            store.initialize()
            test_app = FastAPI()
            test_app.state.paper_store = store
            test_app.include_router(bridge_router)
            client = TestClient(test_app)

            with (
                patch("app.bridge_api.get_settings", return_value=SimpleNamespace(bridge_api_key="")),
                patch.dict("os.environ", {"BRIDGE_API_KEY": ""}, clear=False),
            ):
                r_local = client.get("/api/bridge/status")
                self.assertEqual(r_local.status_code, 200)

                r_proxied_ff = client.get("/api/bridge/status", headers={"X-Forwarded-For": "100.88.1.2"})
                self.assertEqual(r_proxied_ff.status_code, 403)

                r_proxied_fh = client.post(
                    "/api/bridge/smc-params",
                    headers={"X-Forwarded-Host": "radar.tailnet.ts.net"},
                    json={"symbol": "XAUUSDc", "displacement_mult": 0.9, "log_cooldown": False},
                )
                self.assertEqual(r_proxied_fh.status_code, 403)

            with (
                patch("app.bridge_api.get_settings", return_value=SimpleNamespace(bridge_api_key="sec-123")),
                patch.dict("os.environ", {"BRIDGE_API_KEY": "sec-123"}, clear=False),
            ):
                r_auth = client.get(
                    "/api/bridge/status",
                    headers={"X-Forwarded-For": "100.88.1.2", "X-Bridge-Key": "sec-123"},
                )
                self.assertEqual(r_auth.status_code, 200)

    def test_ui_datetime_synced_to_utc_plus_7(self) -> None:
        import os
        import shutil
        import subprocess
        from app.main import load_index_html, load_monthly_audit_html, load_xau_dashboard_html

        index_html = load_index_html()
        dash_html = load_xau_dashboard_html()
        audit_html = load_monthly_audit_html()

        self.assertIn("Asia/Ho_Chi_Minh", index_html)
        self.assertIn("formatChartCrosshairTimeVn", index_html)
        self.assertIn("formatChartTickMarkVn", index_html)
        self.assertNotIn("toLocaleString('vi-VN')", index_html)

        self.assertIn("Asia/Ho_Chi_Minh", dash_html)
        self.assertIn("fmtDateTimeVn(r.reviewed_at)", dash_html)
        self.assertIn("<th>Thời gian (VN)</th>", dash_html)
        self.assertIn("fmtUtcHourRangeToVn", dash_html)
        self.assertIn("fmtSessionWindowLabelVn", dash_html)
        self.assertNotIn("String(r.reviewed_at || '').replace('T', ' ').slice(0, 19)", dash_html)

        self.assertIn("Asia/Ho_Chi_Minh", audit_html)
        self.assertIn("fmtDateTimeVn(s.generated_at)", audit_html)

        node_bin = shutil.which("node")
        if not node_bin:
            return
        js_check = """
const fs = require('fs');
const assert = require('assert');
function extractFns(path, names) {
  const src = fs.readFileSync(path, 'utf8');
  const matches = src.match(/function (parseUtcDate|getVnDateParts|fmtTimeVn|fmtDateTimeVn|toUtcEpochSec|formatChartCrosshairTimeVn|formatChartTickMarkVn|utcHourToVn|vnHourToUtc|fmtUtcHourRangeToVn|fmtSessionWindowLabelVn)\\([^)]*\\) \\{[\\s\\S]*?\\n  \\}/g) || [];
  const wrapped = 'const VN_TIME_ZONE = "Asia/Ho_Chi_Minh";\\n' + matches.join('\\n') + '\\nreturn {' + names.join(',') + '};';
  return new Function(wrapped)();
}
const appFns = extractFns('app/static/js/app.js', ['parseUtcDate','fmtDateTimeVn','toUtcEpochSec','formatChartCrosshairTimeVn','formatChartTickMarkVn']);
assert.strictEqual(appFns.fmtDateTimeVn('2026-12-27T17:00:00Z'), '28/12/2026 00:00:00');
assert.strictEqual(appFns.fmtDateTimeVn('2026-12-27 17:00:00'), '28/12/2026 00:00:00');
assert.strictEqual(appFns.fmtDateTimeVn('2026-12-27T13:58:14+00:00'), '27/12/2026 20:58:14');
assert.strictEqual(appFns.fmtDateTimeVn(''), '-');
const ts = appFns.toUtcEpochSec('2026-12-27T17:30:00Z');
assert.strictEqual(appFns.formatChartCrosshairTimeVn(ts), '28/12/2026 00:30');
assert.strictEqual(appFns.formatChartTickMarkVn(ts, 3), '00:30');
assert.strictEqual(appFns.formatChartTickMarkVn(ts, 2), '28/12');
assert.strictEqual(appFns.formatChartTickMarkVn(ts, 1), '12/2026');
assert.strictEqual(appFns.formatChartTickMarkVn(ts, 0), '2026');

const xauFns = extractFns('app/static/js/xau_app.js', ['fmtTimeVn','fmtDateTimeVn','utcHourToVn','vnHourToUtc','fmtUtcHourRangeToVn','fmtSessionWindowLabelVn']);
assert.strictEqual(xauFns.fmtDateTimeVn('2026-12-27T13:58:14.123456+00:00'), '27/12/2026 20:58:14');
assert.strictEqual(xauFns.fmtTimeVn(Date.parse('2026-12-27T17:05:00Z')), '28/12 00:05');
assert.strictEqual(xauFns.utcHourToVn(6), 13);
assert.strictEqual(xauFns.utcHourToVn(20), 3);
assert.strictEqual(xauFns.vnHourToUtc(13), 6);
assert.strictEqual(xauFns.vnHourToUtc(3), 20);
assert.strictEqual(xauFns.fmtUtcHourRangeToVn('21:00-00:29 UTC'), '04:00–07:29 VN (UTC+7)');
assert.strictEqual(xauFns.fmtUtcHourRangeToVn('14:00-21:00 UTC'), '21:00–04:00 VN (UTC+7)');
assert.strictEqual(xauFns.fmtSessionWindowLabelVn('Phiên Á (22:00–07:00 UTC) & Cuối tuần'), 'Phiên Á (05:00–14:00 VN, UTC+7) & Cuối tuần');
assert.strictEqual(xauFns.fmtSessionWindowLabelVn('Âu–Mỹ (06:00–20:00 UTC) (13:00–03:00 VN)'), 'Âu–Mỹ (13:00–03:00 VN, UTC+7)');
assert.strictEqual(xauFns.fmtSessionWindowLabelVn('06:00–20:00 UTC (13:00–03:00 VN)'), '13:00–03:00 VN (UTC+7)');

const maFns = extractFns('app/static/js/monthly_audit.js', ['fmtDateTimeVn']);
assert.strictEqual(maFns.fmtDateTimeVn('2026-12-27T17:00:00Z'), '28/12/2026 00:00:00');
assert.strictEqual(maFns.fmtDateTimeVn('2026-12-27 17:00:00'), '28/12/2026 00:00:00');
"""
        env = dict(os.environ)
        env["TZ"] = "UTC"
        res = subprocess.run([node_bin, "-e", js_check], capture_output=True, text=True, env=env, check=False)
        self.assertEqual(res.returncode, 0, msg=res.stderr or res.stdout)


if __name__ == "__main__":
    unittest.main()

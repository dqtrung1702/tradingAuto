from __future__ import annotations

from pathlib import Path
import tempfile
import unittest

from app.config import Settings
from app.experimental_flows import (
    DEFAULT_EXPERIMENTAL_FLOWS,
    FlowConfig,
    FlowManager,
)
from app.market_data import MT5MarketDataService
from app.paper_api import PaperTradingService
from app.paper_store import PaperStore
from app.smc_auto import SMCAutoEngine
from tests.flow_test_support import create_isolated_experimental_flow_manager


class _DummyMT5:
    def fetch_bars(self, *args, **kwargs):
        return []


class TestUnifiedFlows(unittest.TestCase):
    def test_catalog_contains_all_32_peer_flows(self) -> None:
        flow_ids = {c.flow_id for c in DEFAULT_EXPERIMENTAL_FLOWS}
        expected = {
            "X1", "X2", "X3", "X4", "X5", "X6", "X7", "X8", "X9", "X10", "X11",
            "B1", "B2", "B3", "B4", "B5", "B6", "B7", "B8", "B9", "B10", "B11", "B12",
            "G1", "G2", "G4",
            "E1", "E2", "E3",
            "J1",
            "T1",
            "O1", "O2", "O3",
        }
        self.assertEqual(flow_ids, expected)
        self.assertEqual(len(DEFAULT_EXPERIMENTAL_FLOWS), 34)
        db_paths = [c.db_path for c in DEFAULT_EXPERIMENTAL_FLOWS]
        self.assertEqual(len(db_paths), len(set(db_paths)))
        self.assertIs(FlowConfig, type(DEFAULT_EXPERIMENTAL_FLOWS[0]))

    def test_manager_migrates_auto_state_and_updates_peer_flows(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            db_path = tmp_path / "paper_trading.sqlite3"
            store = PaperStore(db_path)
            store.initialize()
            from dataclasses import replace as _dc_replace

            base_auto = store.get_auto_state("XAUUSDc")
            store.save_auto_state(
                _dc_replace(
                    base_auto,
                    enabled=False,
                    trigger_tf="5min",
                    setup_tf="1h",
                    macro_tf="4h",
                    l1_live_mode=False,
                    l2_enabled=True,
                    l2_live_mode=False,
                    l2_trigger_tf="15min",
                    l2_setup_tf="1h",
                    l2_macro_tf="4h",
                ),
                symbol="XAUUSDc",
            )
            settings = Settings(_env_file=None, paper_db_path=str(db_path))
            md = MT5MarketDataService(settings, _DummyMT5())
            mgr = create_isolated_experimental_flow_manager(
                tmp_path, FlowManager, md, settings, config_store=store
            )
            self.assertEqual(len(mgr.runners), 34)
            self.assertFalse(mgr.runners["X1"].config.enabled)
            self.assertFalse(mgr.runners["X1"].config.live_mode)
            self.assertTrue(mgr.runners["X5"].config.enabled)
            self.assertFalse(mgr.runners["X5"].config.live_mode)

            snap = mgr.update_flow_config("X1", enabled=True)
            self.assertTrue(snap["enabled"])
            self.assertEqual(snap["flow_id"], "X1")

    def test_smc_auto_delegates_when_unified_manager_attached(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            db_path = tmp_path / "paper_trading.sqlite3"
            store = PaperStore(db_path)
            store.initialize()
            settings = Settings(_env_file=None, paper_db_path=str(db_path))
            md = MT5MarketDataService(settings, _DummyMT5())
            svc = PaperTradingService(store, md)
            mgr = create_isolated_experimental_flow_manager(
                tmp_path, FlowManager, md, settings, config_store=store
            )

            eng_standalone = SMCAutoEngine(store, md, settings, svc, symbol="XAUUSDc")
            self.assertFalse(eng_standalone._flow_delegated_to_unified(1))
            self.assertFalse(eng_standalone._flow_delegated_to_unified(2))

            eng_unified = SMCAutoEngine(
                store, md, settings, svc, symbol="XAUUSDc", experimental_flows=mgr
            )
            self.assertTrue(eng_unified._flow_delegated_to_unified(1))
            self.assertTrue(eng_unified._flow_delegated_to_unified(2))

    def test_api_update_flow_config_accepts_json_body(self) -> None:
        from unittest.mock import MagicMock

        from fastapi.testclient import TestClient

        from app.main import app

        mock_mgr = MagicMock()
        mock_mgr.update_flow_config.return_value = {"flow_id": "X1", "live_mode": True}
        prev = getattr(app.state, "experimental_flows", None)
        app.state.experimental_flows = mock_mgr
        try:
            client = TestClient(app)
            resp_on = client.post("/api/flows/X1/config", json={"live_mode": True})
            self.assertEqual(resp_on.status_code, 200)
            self.assertEqual(resp_on.json(), {"flow_id": "X1", "live_mode": True})
            self.assertEqual(mock_mgr.update_flow_config.call_args.args, ("X1",))
            self.assertIs(mock_mgr.update_flow_config.call_args.kwargs.get("live_mode"), True)

            mock_mgr.update_flow_config.return_value = {"flow_id": "X1", "live_mode": False}
            resp_off = client.post("/api/flows/X1/config", json={"live_mode": False})
            self.assertEqual(resp_off.status_code, 200)
            self.assertEqual(resp_off.json(), {"flow_id": "X1", "live_mode": False})
            self.assertEqual(mock_mgr.update_flow_config.call_args.args, ("X1",))
            self.assertIs(mock_mgr.update_flow_config.call_args.kwargs.get("live_mode"), False)

            resp_bad = client.post("/api/flows/X1/config", json={"unknown_field": 1})
            self.assertEqual(resp_bad.status_code, 422)
        finally:
            app.state.experimental_flows = prev

    def test_api_trigger_flow_boss_endpoints_and_dashboard_button(self) -> None:
        from unittest.mock import MagicMock

        from fastapi.testclient import TestClient

        from app.main import app, load_xau_dashboard_html

        dash_html = load_xau_dashboard_html()
        self.assertIn("triggerBossManually", dash_html)
        self.assertIn("expTriggerBossBtn-", dash_html)
        self.assertIn("/trigger-boss", dash_html)
        self.assertIn("bossToastContainer", dash_html)
        self.assertIn("showBossCompletionToast", dash_html)
        self.assertIn("cancelBossQueuedJob", dash_html)
        self.assertIn("/api/boss/queue/", dash_html)

        mock_mgr = MagicMock()
        prev_mgr = getattr(app.state, "experimental_flows", None)
        prev_auto = getattr(app.state, "smc_auto_engine", None)
        fake_auto = object()
        app.state.smc_auto_engine = fake_auto
        try:
            client = TestClient(app)

            app.state.experimental_flows = None
            r_uninit = client.post("/api/flows/X1/trigger-boss")
            self.assertEqual(r_uninit.status_code, 503)

            app.state.experimental_flows = mock_mgr
            mock_mgr.trigger_boss_manual.return_value = {
                "status": "queued",
                "flow_id": "X1",
                "boss_trigger_id": "MANUAL(X1)",
                "signal_id": "MANUAL:X1:1780000000000",
                "symbol": "XAUUSDc",
                "mode": "paper",
                "timeframes": {"ltf": "9min", "mtf": "45min", "htf": "3h"},
            }
            r_ok = client.post("/api/flows/X1/trigger-boss")
            self.assertEqual(r_ok.status_code, 200)
            self.assertEqual(r_ok.json()["boss_trigger_id"], "MANUAL(X1)")
            mock_mgr.trigger_boss_manual.assert_called_with("X1", auto_manager=fake_auto)

            r_ok_paper = client.post("/api/paper/experimental-flows/B4/trigger-boss")
            self.assertEqual(r_ok_paper.status_code, 200)
            mock_mgr.trigger_boss_manual.assert_called_with("B4", auto_manager=fake_auto)

            mock_mgr.trigger_boss_manual.side_effect = LookupError("Không tìm thấy luồng")
            self.assertEqual(client.post("/api/flows/UNKNOWN/trigger-boss").status_code, 404)

            mock_mgr.trigger_boss_manual.side_effect = ValueError("Luồng Boss đang TẮT")
            self.assertEqual(client.post("/api/flows/X1/trigger-boss").status_code, 409)

            mock_mgr.trigger_boss_manual.side_effect = OverflowError("Hàng đợi đầy")
            self.assertEqual(client.post("/api/flows/X1/trigger-boss").status_code, 429)

            mock_mgr.trigger_boss_manual.side_effect = RuntimeError("Chưa có giá")
            self.assertEqual(client.post("/api/flows/X1/trigger-boss").status_code, 503)

            prev_boss = getattr(app.state, "boss_flow", None)
            try:
                app.state.boss_flow = None
                self.assertEqual(client.post("/api/boss/queue/job-1/cancel").status_code, 503)

                mock_boss = MagicMock()
                app.state.boss_flow = mock_boss
                mock_boss.cancel_pending_job.return_value = {"ok": True, "cancelled": {"job_id": "job-1"}}
                r_cancel_ok = client.post("/api/boss/queue/job-1/cancel")
                self.assertEqual(r_cancel_ok.status_code, 200)
                self.assertTrue(r_cancel_ok.json()["ok"])

                mock_boss.cancel_pending_job.return_value = {
                    "ok": False,
                    "reason": "already_running",
                    "message": "Đang chạy",
                }
                self.assertEqual(client.post("/api/boss/queue/job-1/cancel").status_code, 409)

                mock_boss.cancel_pending_job.return_value = {
                    "ok": False,
                    "reason": "not_found",
                    "message": "Không thấy",
                }
                self.assertEqual(client.post("/api/boss/queue/job-1/cancel").status_code, 404)
            finally:
                app.state.boss_flow = prev_boss
        finally:
            app.state.experimental_flows = prev_mgr
            app.state.smc_auto_engine = prev_auto


if __name__ == "__main__":
    unittest.main()

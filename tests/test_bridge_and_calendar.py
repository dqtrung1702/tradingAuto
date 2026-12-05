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
        from app.main import load_index_html

        html = load_index_html()
        self.assertIn('id="tab-plan"', html)
        self.assertIn('id="screen-plan"', html)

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
        local = TestClient(main_app, raise_server_exceptions=False)
        url = "/api/paper/auto/control"
        body = {"symbol": "XAUUSDc", "action": "pause"}

        with patch("app.main.get_settings", return_value=SimpleNamespace(api_key="k-secret")):
            # IP ngoài, không key / sai key -> 403
            self.assertEqual(remote.post(url, json=body).status_code, 403)
            self.assertEqual(remote.post(url, json=body, headers={"X-Radar-Key": "sai"}).status_code, 403)
            # IP ngoài, đúng key -> qua middleware (kết quả handler khác 403)
            self.assertNotEqual(remote.post(url, json=body, headers={"X-Radar-Key": "k-secret"}).status_code, 403)
            # Loopback không cần key
            self.assertNotEqual(local.post(url, json=body).status_code, 403)
            # Bridge có cơ chế riêng (không bị middleware chặn trước)
            self.assertNotEqual(remote.post("/api/bridge/smc-params", json={"symbol": "XAUUSDc"}).status_code, 0)

        # Không cấu hình API_KEY -> IP ngoài bị chặn hoàn toàn với API thay đổi trạng thái
        with patch("app.main.get_settings", return_value=SimpleNamespace(api_key=None)):
            self.assertEqual(remote.post(url, json=body, headers={"X-Radar-Key": "k-secret"}).status_code, 403)


if __name__ == "__main__":
    unittest.main()

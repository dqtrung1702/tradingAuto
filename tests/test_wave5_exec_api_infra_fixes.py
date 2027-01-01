from __future__ import annotations

from datetime import datetime, timezone
from decimal import Decimal
import json
import os
from pathlib import Path
import sqlite3
import tempfile
import unittest
from unittest.mock import patch

import pandas as pd

from app import bridge_api, config_ledger, econ_calendar, flow_storage_identity, notifier, routine_state
from app.ohlcv_store import ParquetOHLCVStore
from app.paper_api import _snap_price
from app.paper_store import PaperStore
from app.paper_trading import PaperPosition, PaperTrade, PaperTradingError, Quote, SymbolSpec, entry_price


class TestWave5EconCalendarFixes(unittest.TestCase):
    def test_transform_accepts_naive_now_utc(self) -> None:
        raw = [
            {
                "title": "Non-Farm Employment Change",
                "country": "USD",
                "date": "2027-01-15T13:30:00Z",
                "impact": "High",
            }
        ]
        naive_now = datetime(2027, 1, 15, 10, 0, 0)
        res = econ_calendar.transform_raw_calendar_events(raw, now_utc=naive_now)
        self.assertEqual(len(res["news_blackout_windows"]), 1)

    def test_yellow_holidays_do_not_drop_extra_currencies_when_threshold_gt_2(self) -> None:
        raw = [
            {"title": "Bank Holiday A", "country": "USD", "date": "2027-01-15T00:00:00Z", "impact": "Holiday"},
            {"title": "Bank Holiday B", "country": "GBP", "date": "2027-01-15T00:00:00Z", "impact": "Holiday"},
        ]
        now_utc = datetime(2027, 1, 15, 1, 0, 0, tzinfo=timezone.utc)
        with patch.object(econ_calendar, "MULTI_BANK_HOLIDAY_MIN_CURRENCIES", 3):
            res = econ_calendar.transform_raw_calendar_events(raw, now_utc=now_utc)
        self.assertEqual(len(res["news_blackout_windows"]), 0)
        self.assertEqual(len(res["thin_liquidity_windows"]), 2)
        titles = {w["title"] for w in res["thin_liquidity_windows"]}
        self.assertIn("USD Holiday: Bank Holiday A", titles)
        self.assertIn("GBP Holiday: Bank Holiday B", titles)

    def test_merge_same_slot_window_handles_bad_min_pool_score_and_preserves_red_tier(self) -> None:
        existing = {
            "title": "Holiday A",
            "currencies": ["USD"],
            "start_utc": "2027-01-15T00:00:00+00:00",
            "end_utc": "2027-01-15T23:59:59+00:00",
            "min_pool_score": "not_a_number",
            "holiday_tier": "yellow",
        }
        cand = {
            "title": "Holiday B",
            "currencies": ["USD"],
            "start_utc": "2027-01-15T00:00:00+00:00",
            "end_utc": "2027-01-15T23:59:59+00:00",
            "min_pool_score": 4.0,
            "holiday_tier": "red",
        }
        merged = econ_calendar._merge_same_slot_window(existing, cand)
        self.assertEqual(merged["min_pool_score"], 4.0)
        self.assertEqual(merged["holiday_tier"], "red")

    def test_fetch_ignores_non_list_cache_events(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            data_dir = Path(td)
            now_utc = datetime(2027, 1, 15, 10, 0, 0, tzinfo=timezone.utc)
            (data_dir / "econ_calendar_cache.json").write_text(
                json.dumps({"fetched_at": now_utc.isoformat(), "events": {"bad": "dict"}}),
                encoding="utf-8",
            )
            res = econ_calendar.fetch_and_update_events(data_dir, now_utc=now_utc)
            self.assertFalse(res["ok"])
            self.assertEqual(res["source"], "offline_empty")


class TestWave5ExecutionAndStoreFixes(unittest.TestCase):
    def _spec(self) -> SymbolSpec:
        return SymbolSpec(
            symbol="XAUUSDc",
            digits=2,
            tick_size=Decimal("0.01"),
            volume_min=Decimal("0.01"),
            volume_max=Decimal("100.00"),
            volume_step=Decimal("0.01"),
            contract_size=Decimal("100"),
            currency_base="XAU",
            currency_profit="USD",
            currency_margin="USD",
            trade_calc_mode=2,
        )

    def test_snap_price_rejects_nan_and_infinity(self) -> None:
        spec = self._spec()
        with self.assertRaises(PaperTradingError):
            _snap_price(Decimal("NaN"), spec)
        with self.assertRaises(PaperTradingError):
            _snap_price(Decimal("Infinity"), spec)

    def test_validate_quote_rejects_bool_time_msc(self) -> None:
        bad_q = Quote(
            symbol="XAUUSDc",
            time_msc=True,
            bid=Decimal("2600.00"),
            ask=Decimal("2600.50"),
            cursor="c1",
        )
        with self.assertRaises(PaperTradingError):
            entry_price("buy", bad_q)

    def test_paper_store_validations_and_lifecycle_single_update(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            db_path = Path(td) / "paper.sqlite3"
            store = PaperStore(db_path)
            store.initialize(initial_balance=Decimal("1000"), leverage=200)

            with self.assertRaises(PaperTradingError):
                store.reset_balance_and_baseline(Decimal("NaN"))
            with self.assertRaises(PaperTradingError):
                store.reset_balance_and_baseline(Decimal("-10"))

            store.reset_balance_and_baseline(Decimal("2500"), baseline_date="2027-01-15")
            self.assertEqual(store.get_account().balance, Decimal("2500"))

            pos = PaperPosition(
                position_id="pos-1",
                symbol="XAUUSDc",
                side="buy",
                volume=Decimal("0.10"),
                entry_price=Decimal("2600.00"),
                stop_loss=Decimal("2590.00"),
                take_profit=Decimal("2620.00"),
                opened_at_msc=1_700_000_000_000,
                margin_used=Decimal("130.00"),
            )
            store.open_position(pos, origin="auto_smc")

            with self.assertRaises(PaperTradingError):
                store.save_position_lifecycle("pos-1", initial_risk=Decimal("NaN"))

            store.save_position_lifecycle(
                "pos-1",
                tp_extensions=2,
                defensive_locked=True,
                initial_risk=Decimal("10.00"),
                partial_tp_done=True,
            )
            lc = store.get_position_lifecycle("pos-1")
            self.assertIsNotNone(lc)
            assert lc is not None
            self.assertEqual(lc["tp_extensions"], 2)
            self.assertTrue(lc["defensive_locked"])
            self.assertEqual(lc["initial_risk"], Decimal("10.00"))
            self.assertTrue(lc["partial_tp_done"])

            bad_trade = PaperTrade(
                position=pos,
                exit_price=Decimal("NaN"),
                closed_at_msc=1_700_000_100_000,
                reason="manual",
                realized_pnl=Decimal("5.00"),
            )
            with self.assertRaises(PaperTradingError):
                store.close_position("pos-1", bad_trade)

            good_trade = PaperTrade(
                position=pos,
                exit_price=Decimal("2610.00"),
                closed_at_msc=1_700_000_100_000,
                reason="take_profit",
                realized_pnl=Decimal("100.00"),
            )
            store.close_position(
                "pos-1",
                good_trade,
                close_meta={"close_note": "ok", "ai_score": float("nan")},
            )
            note = store.get_close_note("pos-1")
            self.assertIsNotNone(note)
            assert note is not None
            self.assertIsNone(note["ai_score"])

            store.save_close_note("pos-1", close_note="updated", ai_score=float("inf"))
            note2 = store.get_close_note("pos-1")
            assert note2 is not None
            self.assertIsNone(note2["ai_score"])


class TestWave5OHLCVAndStorageInfraFixes(unittest.TestCase):
    def test_ohlcv_quarantines_corrupt_parquet_and_parses_mixed_datetimes(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            store = ParquetOHLCVStore(td)
            target = store._file_path("1h", "XAUUSDc")
            Path(target).write_bytes(b"corrupt-non-parquet-bytes")

            df = pd.DataFrame(
                {
                    "datetime": ["2027-01-15T00:00:00Z", "2027-01-15T01:00:00.500Z"],
                    "open": [2600.0, 2605.0],
                    "high": [2610.0, 2612.0],
                    "low": [2595.0, 2601.0],
                    "close": [2605.0, 2610.0],
                }
            )
            n = store.merge_frame("1h", "XAUUSDc", df)
            self.assertEqual(n, 2)
            corrupt_files = list(Path(target).parent.glob("data.parquet.corrupt.*"))
            self.assertEqual(len(corrupt_files), 1)
            latest = store.latest_datetime("1h", "XAUUSDc")
            self.assertIsNotNone(latest)

    def test_config_ledger_sanitizes_nan_and_prevents_false_diffs(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            ledger_p = Path(td) / "config_ledger.jsonl"
            cfg = {"symbol": "XAUUSDc", "bad_metric": float("nan"), "rr": 1.5}
            res_same = config_ledger.append_config_ledger_entry(
                flow_id="X1",
                symbol="XAUUSDc",
                old_cfg=cfg,
                new_cfg=dict(cfg),
                actor="test",
                ledger_path=ledger_p,
            )
            self.assertIsNone(res_same)

            cfg2 = {"symbol": "XAUUSDc", "bad_metric": float("inf"), "rr": 2.0}
            res_diff = config_ledger.append_config_ledger_entry(
                flow_id="X1",
                symbol="XAUUSDc",
                old_cfg=cfg,
                new_cfg=cfg2,
                actor="test",
                ledger_path=ledger_p,
            )
            self.assertIsNotNone(res_diff)
            raw_txt = ledger_p.read_text(encoding="utf-8")
            self.assertNotIn("NaN", raw_txt)
            self.assertNotIn("Infinity", raw_txt)

    def test_flow_storage_collision_detects_relative_and_dotdot_aliases(self) -> None:
        a = flow_storage_identity.FlowStorageIdentity(
            symbol="XAUUSDc",
            flow_id="X1",
            mode="paper",
            db_path=Path("data/xau_x1_paper_trading.sqlite3"),
        )
        b = flow_storage_identity.FlowStorageIdentity(
            symbol="XAUUSDc",
            flow_id="X2",
            mode="paper",
            db_path=Path(os.path.join("data", "..", "data", "xau_x1_paper_trading.sqlite3")),
        )
        collisions = flow_storage_identity.find_storage_collisions([a, b])
        self.assertEqual(len(collisions), 1)


class TestWave5NotifierAndRoutineStateFixes(unittest.TestCase):
    def test_notifier_handles_malformed_key_levels_avoid_zones_and_pool_score(self) -> None:
        bucket = {
            "last_price": float("nan"),
            "dealing_range_4h": {"bias_4h": "BUY", "bias_1h": "BUY"},
            "key_levels": [
                {"side": "sell", "price": "bad", "label": "Broken"},
                {"side": "sell", "price": float("inf"), "label": "Inf"},
                {"side": "sell", "price": 2650.5, "label": "PDH"},
                {"side": "buy", "price": 2610.0, "label": "PDL"},
            ],
            "avoid_zones": [
                {"lower": "bad", "upper": 2630.0},
                {"lower": 2620.0, "upper": 2630.0},
            ],
        }
        block = notifier._format_symbol_plan_block("XAUUSDc", bucket)
        self.assertIn("2650.5", block)
        self.assertIn("2610", block)
        self.assertIn("2620", block)

        cb_msg = notifier.format_circuit_breaker_blocked_message(
            symbol="XAUUSDc",
            side="buy",
            entry_price="2600",
            stop_loss="2590",
            take_profit="2620",
            reason="cooldown",
            flow="L2",
            context={"pool_kind": "SFP", "pool_score": "bad_score"},
        )
        self.assertIn("XAUUSDc", cb_msg)

    def test_routine_state_skips_corrupt_closed_trade_row(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            db_path = Path(td) / "paper_trading.sqlite3"
            store = PaperStore(db_path)
            store.initialize(initial_balance=Decimal("1000"), leverage=200)
            pos = PaperPosition(
                position_id="good-1",
                symbol="XAUUSDc",
                side="buy",
                volume=Decimal("0.10"),
                entry_price=Decimal("2600.00"),
                stop_loss=Decimal("2590.00"),
                take_profit=Decimal("2620.00"),
                opened_at_msc=1_700_000_000_000,
                margin_used=Decimal("130.00"),
            )
            store.open_position(pos, origin="auto_smc")
            store.close_position(
                "good-1",
                PaperTrade(
                    position=pos,
                    exit_price=Decimal("2620.00"),
                    closed_at_msc=1_700_000_500_000,
                    reason="take_profit",
                    realized_pnl=Decimal("200.00"),
                ),
            )
            conn = sqlite3.connect(db_path)
            try:
                conn.execute(
                    """
                    INSERT INTO closed_trades (
                        position_id, symbol, side, volume, entry_price, stop_loss, take_profit,
                        opened_at_msc, margin_used, exit_price, closed_at_msc, reason, realized_pnl
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        "bad-1",
                        "XAUUSDc",
                        "buy",
                        "0.10",
                        "NOT_A_DECIMAL",
                        "2590.00",
                        "2620.00",
                        1_700_000_000_000,
                        "130.00",
                        "2610.00",
                        1_700_000_600_000,
                        "manual",
                        "10.00",
                    ),
                )
                conn.commit()
            finally:
                conn.close()

            rows = routine_state.load_closed_trades_readonly(db_path, cutoff_msc=0)
            self.assertEqual(len(rows), 1)
            self.assertEqual(rows[0]["position_id"], "good-1")


class TestWave5BridgeApiFixes(unittest.TestCase):
    def test_bridge_audit_data_uses_store_data_dir(self) -> None:
        from fastapi import FastAPI
        from fastapi.testclient import TestClient

        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            data_dir = root / "data"
            tuning_dir = data_dir / "tuning"
            tuning_dir.mkdir(parents=True, exist_ok=True)
            db_path = data_dir / "paper_trading.sqlite3"
            store = PaperStore(db_path)
            store.initialize(initial_balance=Decimal("1000"), leverage=200)
            now_iso = datetime.now(timezone.utc).isoformat()
            (tuning_dir / "param_changes.jsonl").write_text(
                json.dumps({"logged_at": now_iso, "symbol": "XAUUSDc", "param": "swing_left", "old": 2, "new": 3}) + "\n",
                encoding="utf-8",
            )
            (tuning_dir / "live_journal.jsonl").write_text(
                json.dumps({"logged_at": now_iso, "event": "test_ev"}) + "\n",
                encoding="utf-8",
            )

            app = FastAPI()
            app.include_router(bridge_api.router)
            app.state.paper_store = store
            app.state.root_dir = root
            client = TestClient(app)

            with patch.dict(os.environ, {"BRIDGE_API_KEY": ""}, clear=False):
                resp = client.get("/api/bridge/audit-data?days=7")
            self.assertEqual(resp.status_code, 200)
            body = resp.json()
            self.assertEqual(len(body["param_changes"]), 1)
            self.assertEqual(body["param_changes"][0]["param"], "swing_left")
            self.assertEqual(len(body["live_journal"]), 1)
            self.assertEqual(body["live_journal"][0]["event"], "test_ev")


if __name__ == "__main__":
    unittest.main()

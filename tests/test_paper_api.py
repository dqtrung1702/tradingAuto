from __future__ import annotations

import asyncio
from collections import namedtuple
from decimal import Decimal
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import time
import unittest
from unittest.mock import patch

from fastapi import FastAPI
from fastapi.testclient import TestClient

from app import ingestion, main, market_data, paper_api
from app.config import Settings
from app.market_data import MT5MarketDataService
from app.paper_store import PaperStore
from app.paper_trading import PaperPosition, Quote


RawTick = namedtuple(
    "RawTick",
    "time bid ask last volume time_msc flags volume_real",
)


class FakeMT5:
    COPY_TICKS_ALL = 0

    def __init__(self) -> None:
        self.initialize_calls = 0
        self.shutdown_calls = 0
        self.initialize_failures = 0
        self.selected_symbols: set[str] = set()
        self.replay_unavailable = False
        self.forbidden_calls = {"account_info": 0, "positions_get": 0, "order_send": 0}
        self.specs = {
            symbol: SimpleNamespace(
                name=symbol,
                digits=2,
                trade_tick_size=0.01,
                volume_min=0.01,
                volume_max=100.0,
                volume_step=0.01,
                trade_contract_size=100.0,
                currency_base={"XAUUSD": "XAU", "EURUSD": "EUR", "USDJPY": "USD"}[symbol],
                currency_profit={"XAUUSD": "USD", "EURUSD": "USD", "USDJPY": "JPY"}[symbol],
                currency_margin="USD",
                trade_calc_mode=2,
            )
            for symbol in ("XAUUSD", "EURUSD", "USDJPY")
        }
        self.ticks: dict[str, list[RawTick]] = {}
        self.set_quote("XAUUSD", 2000.0, 2000.5)
        self.set_quote("EURUSD", 1.1, 1.1002)
        self.set_quote("USDJPY", 150.0, 150.01)

    def set_quote(self, symbol: str, bid: float, ask: float) -> None:
        time_msc = int(time.time() * 1000)
        self.ticks.setdefault(symbol, []).append(
            RawTick(
                time=time_msc // 1000,
                bid=bid,
                ask=ask,
                last=bid,
                volume=1.0,
                time_msc=time_msc,
                flags=4,
                volume_real=1.0,
            )
        )

    def initialize(self, **_kwargs) -> bool:
        self.initialize_calls += 1
        return self.initialize_calls > self.initialize_failures

    def last_error(self):
        return -100, "terminal unavailable"

    def symbol_select(self, symbol: str, enabled: bool) -> bool:
        if enabled:
            self.selected_symbols.add(symbol)
        else:
            self.selected_symbols.discard(symbol)
        return True

    def symbols_get(self):
        return tuple(self.specs.values())

    def symbol_info(self, symbol: str):
        return self.specs.get(symbol)

    def symbol_info_tick(self, symbol: str):
        ticks = self.ticks.get(symbol, [])
        return ticks[-1] if ticks else None

    def copy_ticks_from(self, symbol: str, start_seconds: float, count: int, _flags: int):
        start_msc = int(start_seconds * 1000)
        return tuple(
            tick for tick in self.ticks.get(symbol, [])
            if tick.time_msc >= start_msc
        )[:count]

    def copy_ticks_range(self, symbol: str, start_seconds: int, end_seconds: int, _flags: int):
        if self.replay_unavailable:
            return None
        start_msc = start_seconds * 1000
        end_msc = end_seconds * 1000
        return tuple(
            tick for tick in self.ticks.get(symbol, [])
            if start_msc <= tick.time_msc <= end_msc
        )

    def shutdown(self) -> None:
        self.shutdown_calls += 1

    def account_info(self):
        self.forbidden_calls["account_info"] += 1
        raise AssertionError("paper trading must not read the MT5 account")

    def positions_get(self):
        self.forbidden_calls["positions_get"] += 1
        raise AssertionError("paper trading must not read MT5 positions")

    def order_send(self, _request):
        self.forbidden_calls["order_send"] += 1
        raise AssertionError("paper trading must not send MT5 orders")


class PaperApiTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temp_dir = TemporaryDirectory()
        self.addCleanup(self.temp_dir.cleanup)
        self.settings = Settings(
            _env_file=None,
            paper_db_path=str(Path(self.temp_dir.name) / "paper.sqlite3"),
        )
        self.store = PaperStore(Path(self.settings.paper_db_path))
        self.store.initialize()
        self.mt5 = FakeMT5()
        self.mt5_patch = patch.object(ingestion, "mt5", self.mt5)
        self.mt5_patch.start()
        self.addCleanup(self.mt5_patch.stop)
        self.market_data = MT5MarketDataService(
            self.settings,
            feed=ingestion.MT5Feed(self.settings),
        )
        asyncio.run(self.market_data.start())
        self.service = paper_api.PaperTradingService(self.store, self.market_data)
        asyncio.run(self.service.recover())
        test_app = FastAPI()
        test_app.state.paper_service = self.service
        test_app.include_router(paper_api.router)
        self.client = TestClient(test_app)
        self.addCleanup(self.client.close)

    def order_payload(self) -> dict[str, str]:
        return {
            "symbol": "XAUUSD",
            "side": "buy",
            "volume": "0.10",
            "stop_loss": "1990.00",
            "take_profit": "2020.00",
        }

    def open_position(self) -> dict:
        response = self.client.post("/api/paper/positions", json=self.order_payload())
        self.assertEqual(response.status_code, 201, response.text)
        return response.json()

    def test_status_exposes_feed_recovery_and_quote_age(self) -> None:
        response = self.client.get("/api/paper/status")

        self.assertEqual(response.status_code, 200)
        status = response.json()
        self.assertTrue(status["connected"])
        self.assertTrue(status["recovery_complete"])
        self.assertTrue(status["can_open"])
        self.assertIn("quote_age_seconds", status)

    def test_initial_feed_outage_without_positions_does_not_poison_recovery(self) -> None:
        unavailable_mt5 = FakeMT5()
        unavailable_mt5.initialize_failures = 2
        with patch.object(ingestion, "mt5", unavailable_mt5):
            disconnected_market = MT5MarketDataService(
                self.settings,
                feed=ingestion.MT5Feed(self.settings),
            )
            asyncio.run(disconnected_market.start())
            disconnected_service = paper_api.PaperTradingService(
                self.store,
                disconnected_market,
            )
            asyncio.run(disconnected_service.recover())

        self.assertTrue(disconnected_service.recovery_complete)
        self.assertIsNone(disconnected_service.recovery_error)

    def test_main_lifespan_owns_one_mt5_session(self) -> None:
        fake_mt5 = FakeMT5()
        with (
            patch.object(main, "get_settings", return_value=self.settings),
            patch.object(ingestion, "mt5", fake_mt5),
            TestClient(main.app) as app_client,
        ):
            response = app_client.get("/api/paper/status")
            page = app_client.get("/")

        self.assertEqual(response.status_code, 200, response.text)
        self.assertTrue(response.json()["connected"])
        self.assertEqual(page.status_code, 200)
        self.assertIn('id="paperConnection"', page.text)
        self.assertEqual(fake_mt5.initialize_calls, 1)
        self.assertEqual(fake_mt5.shutdown_calls, 1)

    def test_watch_subscribes_selected_symbol(self) -> None:
        response = self.client.post("/api/paper/watch", json={"symbol": "EURUSD"})

        self.assertEqual(response.status_code, 200, response.text)
        self.assertEqual(response.json()["selected_symbol"], "EURUSD")
        self.assertIn("EURUSD", self.market_data.watchlist)

    def test_watch_subscribes_currency_conversion_symbol(self) -> None:
        response = self.client.post("/api/paper/watch", json={"symbol": "USDJPY"})

        self.assertEqual(response.status_code, 200, response.text)
        self.assertIn("USDJPY", self.market_data.watchlist)
        self.assertIn(self.settings.symbol, self.market_data.watchlist)

    def test_recover_selects_first_supported_symbol_when_configured_symbol_is_missing(self) -> None:
        settings = Settings(
            _env_file=None,
            symbol="MISSING",
            paper_db_path=str(Path(self.temp_dir.name) / "missing-symbol.sqlite3"),
        )
        market = MT5MarketDataService(settings, feed=ingestion.MT5Feed(settings))
        asyncio.run(market.start())
        service = paper_api.PaperTradingService(self.store, market)

        asyncio.run(service.recover())

        self.assertTrue(market.connected)
        self.assertEqual(service.selected_symbol, "EURUSD")
        self.assertTrue(service.status()["can_open"])

    def test_empty_configured_symbol_starts_unselected_then_uses_first_supported(self) -> None:
        settings = Settings(
            _env_file=None,
            symbol="",
            paper_db_path=str(Path(self.temp_dir.name) / "empty-symbol.sqlite3"),
        )
        market = MT5MarketDataService(settings, feed=ingestion.MT5Feed(settings))
        asyncio.run(market.start())
        service = paper_api.PaperTradingService(self.store, market)

        self.assertEqual(service.selected_symbol, "")

        asyncio.run(service.recover())

        self.assertEqual(service.selected_symbol, "EURUSD")
        self.assertTrue(service.status()["can_open"])

    def test_select_symbol_stores_broker_canonical_name(self) -> None:
        self.mt5.specs["XauUsd.pro"] = SimpleNamespace(
            name="XauUsd.pro",
            digits=2,
            trade_tick_size=0.01,
            volume_min=0.01,
            volume_max=100.0,
            volume_step=0.01,
            trade_contract_size=100.0,
            currency_base="XAU",
            currency_profit="USD",
            currency_margin="USD",
            trade_calc_mode=2,
        )

        self.service.select_symbol("xauusd.PRO")

        self.assertEqual(self.service.selected_symbol, "XauUsd.pro")

    def test_symbols_api_returns_mt5_listing_error(self) -> None:
        with patch.object(
            self.market_data,
            "get_symbols",
            side_effect=market_data.MarketDataError("terminal unavailable"),
        ):
            response = self.client.get("/api/paper/symbols")

        self.assertEqual(response.status_code, 503)
        self.assertIn("terminal unavailable", response.json()["detail"])

    def test_no_supported_symbols_blocks_new_orders(self) -> None:
        for info in self.mt5.specs.values():
            info.trade_calc_mode = -1
        asyncio.run(self.service.recover())

        status = self.client.get("/api/paper/status")
        response = self.client.post("/api/paper/positions", json=self.order_payload())

        self.assertFalse(status.json()["can_open"])
        self.assertFalse(status.json()["recovery_complete"])
        self.assertEqual(response.status_code, 503)
        self.assertIn("Không có symbol MT5 nào được hỗ trợ", response.json()["detail"])
        self.assertEqual(self.store.get_open_positions(), [])

    def test_preview_rejects_symbol_different_from_selection(self) -> None:
        self.service.select_symbol("EURUSD")

        response = self.client.post("/api/paper/preview", json=self.order_payload())

        self.assertEqual(response.status_code, 400)
        self.assertIn("symbol đang được chọn", response.json()["detail"])

    def test_open_rejects_symbol_different_from_selection(self) -> None:
        self.service.select_symbol("EURUSD")

        response = self.client.post("/api/paper/positions", json=self.order_payload())

        self.assertEqual(response.status_code, 400)
        self.assertIn("symbol đang được chọn", response.json()["detail"])
        self.assertEqual(self.store.get_open_positions(), [])

    def test_selection_keeps_open_position_symbols_watched(self) -> None:
        self.service.select_symbol("USDJPY")
        payload = {
            "symbol": "USDJPY",
            "side": "buy",
            "volume": "0.10",
            "stop_loss": "149.00",
            "take_profit": "151.00",
        }
        response = self.client.post("/api/paper/positions", json=payload)
        self.assertEqual(response.status_code, 201, response.text)

        self.service.select_symbol("EURUSD")

        self.assertIn("USDJPY", self.market_data.watchlist)
        self.assertIn("EURUSD", self.market_data.watchlist)

    def test_preview_validates_without_opening_position(self) -> None:
        response = self.client.post("/api/paper/preview", json=self.order_payload())

        self.assertEqual(response.status_code, 200, response.text)
        self.assertEqual(response.json()["entry_price"], "2000.5")
        self.assertEqual(len(self.store.get_open_positions()), 0)

    def test_open_requires_valid_order_and_fresh_quote(self) -> None:
        with patch.object(self.market_data, "get_quote_age_seconds", return_value=6.0):
            stale_response = self.client.post("/api/paper/positions", json=self.order_payload())
        self.assertEqual(stale_response.status_code, 503)
        self.assertEqual(len(self.store.get_open_positions()), 0)

        invalid_payload = self.order_payload()
        invalid_payload["stop_loss"] = "2001.00"
        invalid_response = self.client.post("/api/paper/positions", json=invalid_payload)
        self.assertEqual(invalid_response.status_code, 400)
        self.assertEqual(len(self.store.get_open_positions()), 0)

    def test_open_returns_virtual_position_without_mt5_order(self) -> None:
        opened = self.open_position()

        self.assertEqual(opened["symbol"], "XAUUSD")
        self.assertEqual(opened["entry_price"], "2000.5")
        self.assertEqual(len(self.store.get_open_positions()), 1)
        self.assertIsNotNone(self.store.get_tick_cursor("XAUUSD"))
        self.assertEqual(self.mt5.forbidden_calls, {
            "account_info": 0,
            "positions_get": 0,
            "order_send": 0,
        })

    def test_manual_close_uses_current_close_side_quote(self) -> None:
        opened = self.open_position()
        self.mt5.set_quote("XAUUSD", 2010.0, 2010.5)

        response = self.client.post(
            f"/api/paper/positions/{opened['position_id']}/close"
        )

        self.assertEqual(response.status_code, 200, response.text)
        trade = response.json()
        self.assertEqual(trade["exit_price"], "2010.0")
        self.assertEqual(Decimal(trade["realized_pnl"]), Decimal("95"))
        self.assertEqual(trade["reason"], "manual")

    def test_manual_close_converts_non_usd_profit_currency(self) -> None:
        watched = self.client.post("/api/paper/watch", json={"symbol": "USDJPY"})
        self.assertEqual(watched.status_code, 200, watched.text)
        opened_response = self.client.post(
            "/api/paper/positions",
            json={
                "symbol": "USDJPY",
                "side": "buy",
                "volume": "0.10",
                "stop_loss": "149.00",
                "take_profit": "151.00",
            },
        )
        self.assertEqual(opened_response.status_code, 201, opened_response.text)
        self.mt5.set_quote("USDJPY", 150.50, 150.51)

        response = self.client.post(
            f"/api/paper/positions/{opened_response.json()['position_id']}/close"
        )

        self.assertEqual(response.status_code, 200, response.text)
        expected_pnl_usd = Decimal("4.9") / Decimal("150.51")
        self.assertEqual(Decimal(response.json()["realized_pnl"]), expected_pnl_usd)

    def test_live_tick_triggers_local_stop_exit(self) -> None:
        opened = self.open_position()
        quote = Quote(
            symbol="XAUUSD",
            time_msc=int(time.time() * 1000) + 1,
            bid=Decimal("1989.00"),
            ask=Decimal("1989.50"),
            cursor='{"time_msc":1989000,"bid":1989.0}',
        )

        self.service.process_tick(quote)

        trade = self.store.get_history()[0]
        self.assertEqual(trade.position.position_id, opened["position_id"])
        self.assertEqual(trade.reason, "stop_loss")
        self.assertEqual(trade.exit_price, Decimal("1989.00"))
        self.assertEqual(self.store.get_account().balance, Decimal("385.000"))

    def test_manual_close_requires_fresh_quote(self) -> None:
        opened = self.open_position()
        with patch.object(self.market_data, "get_quote_age_seconds", return_value=6.0):
            response = self.client.post(
                f"/api/paper/positions/{opened['position_id']}/close"
            )

        self.assertEqual(response.status_code, 503)
        self.assertEqual(len(self.store.get_open_positions()), 1)

    def test_closed_position_cannot_realize_pnl_twice(self) -> None:
        opened = self.open_position()
        close_url = f"/api/paper/positions/{opened['position_id']}/close"
        first = self.client.post(close_url)
        balance_after_first_close = self.store.get_account().balance
        second = self.client.post(close_url)

        self.assertEqual(first.status_code, 200, first.text)
        self.assertEqual(second.status_code, 409)
        self.assertEqual(self.store.get_account().balance, balance_after_first_close)
        self.assertEqual(len(self.store.get_history()), 1)

    def test_missing_recovery_history_blocks_new_opens(self) -> None:
        position = PaperPosition(
            position_id="existing-position",
            symbol="XAUUSD",
            side="buy",
            volume=Decimal("0.10"),
            entry_price=Decimal("2000.5"),
            stop_loss=Decimal("1990.0"),
            take_profit=Decimal("2020.0"),
            opened_at_msc=int(self.mt5.ticks["XAUUSD"][0].time_msc) - 1_000,
            margin_used=Decimal("100.025"),
        )
        self.store.open_position(position)
        self.mt5.replay_unavailable = True
        asyncio.run(self.service.recover())

        status = self.client.get("/api/paper/status").json()
        response = self.client.post("/api/paper/positions", json=self.order_payload())

        self.assertFalse(status["recovery_complete"])
        self.assertIsNotNone(status["recovery_error"])
        self.assertEqual(response.status_code, 503)
        self.assertEqual(len(self.store.get_open_positions()), 1)

    def test_snapshot_uses_selected_symbol(self) -> None:
        self.service.select_symbol("EURUSD")
        with (
            patch.object(main.app.state, "paper_service", self.service, create=True),
            patch.object(main, "get_settings", return_value=self.settings),
            patch.object(main, "snapshot_from_store", return_value={"symbol": "EURUSD"}) as analyzer,
        ):
            result = asyncio.run(main.api_snapshot())

        self.assertEqual(result, {"symbol": "EURUSD"})
        analyzer.assert_called_once_with(self.settings, symbol="EURUSD")

    def test_liquidity_pools_use_selected_symbol(self) -> None:
        self.service.select_symbol("EURUSD")
        with (
            patch.object(main.app.state, "paper_service", self.service, create=True),
            patch.object(main, "get_settings", return_value=self.settings),
            patch.object(main, "liquidity_pools", return_value={"pools": []}) as analyzer,
        ):
            result = asyncio.run(main.api_liquidity_pools(tf="15min"))

        self.assertEqual(result, {"pools": []})
        analyzer.assert_called_once_with(
            self.settings,
            symbol="EURUSD",
            timeframe="15min",
        )

    def test_snapshot_does_not_fall_back_when_selected_symbol_has_no_data(self) -> None:
        self.service.select_symbol("EURUSD")
        with (
            patch.object(main.app.state, "paper_service", self.service, create=True),
            patch.object(main, "get_settings", return_value=self.settings),
            patch.object(
                main,
                "snapshot_from_store",
                side_effect=lambda _settings, *, symbol: None if symbol == "EURUSD" else {"symbol": "XAUUSDm"},
            ) as analyzer,
        ):
            with self.assertRaises(main.HTTPException) as raised:
                asyncio.run(main.api_snapshot())

        self.assertEqual(raised.exception.status_code, 404)
        self.assertIn("EURUSD", raised.exception.detail)
        analyzer.assert_called_once_with(self.settings, symbol="EURUSD")


if __name__ == "__main__":
    unittest.main()

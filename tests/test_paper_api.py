from __future__ import annotations

import asyncio
from collections import namedtuple
from decimal import Decimal
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import time
import unittest
from unittest.mock import Mock, patch

from fastapi import FastAPI
from fastapi.testclient import TestClient

from app import ingestion, main, market_data, paper_api
from app.config import Settings
from app.market_data import MT5MarketDataService
from app.paper_store import PaperAutoState, PaperStore
from app.paper_trading import PaperPosition, Quote
from app.smc_auto import SMCAutoEngine
from app.paper_api import PaperTradingError, TradingUnavailableError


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
                currency_base={"XAUUSDm": "XAU", "EURUSD": "EUR", "USDJPY": "USD"}[symbol],
                currency_profit={"XAUUSDm": "USD", "EURUSD": "USD", "USDJPY": "JPY"}[symbol],
                currency_margin="USD",
                trade_calc_mode=2,
            )
            for symbol in ("XAUUSDm", "EURUSD", "USDJPY")
        }
        self.ticks: dict[str, list[RawTick]] = {}
        self.set_quote("XAUUSDm", 2000.0, 2000.5)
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
        self.app = test_app
        test_app.state.paper_service = self.service
        test_app.include_router(paper_api.router)
        self.client = TestClient(test_app)
        self.addCleanup(self.client.close)

    def order_payload(self) -> dict[str, str]:
        return {
            "symbol": "XAUUSDm",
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
            patch.object(
                SMCAutoEngine,
                "schedule_history_warmup",
                autospec=True,
            ) as schedule_warmup,
            TestClient(main.app) as app_client,
        ):
            response = app_client.get("/api/paper/status")
            auto_response = app_client.get("/api/paper/auto/status")
            page = app_client.get("/")

        self.assertEqual(response.status_code, 200, response.text)
        self.assertTrue(response.json()["connected"])
        self.assertEqual(auto_response.status_code, 200, auto_response.text)
        self.assertEqual(auto_response.json()["mode"], "off")
        self.assertTrue(hasattr(app_client.app.state, "smc_auto_engine"))
        self.assertEqual(page.status_code, 200)
        self.assertIn('id="paperConnection"', page.text)
        self.assertEqual(fake_mt5.initialize_calls, 1)
        self.assertEqual(fake_mt5.shutdown_calls, 1)
        schedule_warmup.assert_called_once_with(
            app_client.app.state.smc_auto_engine,
            self.settings.symbol,
        )

    def test_paper_page_contains_auto_controls_and_status_region(self) -> None:
        page = asyncio.run(main.index())
        markup = page.body.decode()

        self.assertIn(">Enable auto</button>", markup)
        self.assertIn(">Pause auto</button>", markup)
        self.assertIn('id="autoStatus" role="status" aria-live="polite"', markup)
        for field in (
            "mode",
            "symbol",
            "bias",
            "setup_stage",
            "day_pnl",
            "daily_loss_limit",
            "entry_block_reason",
            "history_state",
            "history_attempt",
            "history_progress",
            "history_error",
        ):
            self.assertIn(f'id="auto-{field}"', markup)
            self.assertIn(f"status.{field}", markup)
        self.assertIn("'/api/paper/auto/status'", markup)
        self.assertIn("'/api/paper/auto/control'", markup)
        self.assertIn("'/api/paper/auto/strategy'", markup)
        self.assertIn('id="autoStrategyMode"', markup)
        self.assertIn('<option value="smc" selected>', markup)
        for field in (
            "local_bias",
            "advisory_h4_bias",
            "cycle_snapshot",
            "latest_gate",
            "fills_per_hour",
            "cycles_per_hour",
            "funnel_counts",
            "diagnostics",
        ):
            self.assertIn(f'id="auto-{field}"', markup)
            self.assertIn(f"status.{field}", markup)
        for cycle_field in (
            "fill_count",
            "planned_loss_to_stop",
            "actual_realized_pnl",
            "stop_loss",
            "take_profit",
        ):
            self.assertIn(f"cycle.{cycle_field}", markup)
        self.assertIn("strategySelect.disabled", markup)
        self.assertIn("status.cycle_snapshot.status === 'active'", markup)
        self.assertIn(".textContent =", markup)
        self.assertIn("JSON.stringify(value)", markup)

    def test_auto_strategy_endpoint_persists_mode_without_changing_enabled_state(self) -> None:
        engine = SMCAutoEngine(
            self.store, self.market_data, self.settings, self.service
        )
        engine.initialize()
        self.app.state.smc_auto_engine = engine

        response = self.client.post(
            "/api/paper/auto/strategy", json={"strategy_mode": "scalp_9m_3m"}
        )
        saved = self.client.get("/api/paper/auto/status")

        self.assertEqual(response.status_code, 200, response.text)
        self.assertEqual(response.json()["strategy_mode"], "scalp_9m_3m")
        self.assertEqual(saved.json()["strategy_mode"], "scalp_9m_3m")
        self.assertEqual(response.json()["mode"], "off")
        self.assertFalse(self.store.get_auto_state().enabled)

    def test_auto_strategy_endpoint_rejects_invalid_modes_and_extra_fields(self) -> None:
        engine = SMCAutoEngine(
            self.store, self.market_data, self.settings, self.service
        )
        engine.initialize()
        self.app.state.smc_auto_engine = engine

        invalid_mode = self.client.post(
            "/api/paper/auto/strategy", json={"strategy_mode": "scalp"}
        )
        extra_field = self.client.post(
            "/api/paper/auto/strategy",
            json={"strategy_mode": "smc", "enabled": True},
        )

        self.assertEqual(invalid_mode.status_code, 422)
        self.assertEqual(extra_field.status_code, 422)
        self.assertFalse(self.store.get_auto_state().enabled)

    def test_auto_strategy_change_is_rejected_while_cycle_is_open(self) -> None:
        engine = SMCAutoEngine(
            self.store, self.market_data, self.settings, self.service
        )
        engine.initialize()
        engine.set_strategy_mode("scalp_9m_3m")
        self.app.state.smc_auto_engine = engine
        self.service.open_scalp_cycle_with_risk(
            "XAUUSDm", "buy", Decimal("1999.50"), Decimal("1.00")
        )

        response = self.client.post(
            "/api/paper/auto/strategy", json={"strategy_mode": "smc"}
        )

        self.assertEqual(response.status_code, 409, response.text)
        self.assertIn("active scalp cycle", response.json()["detail"])
        self.assertEqual(engine.status().strategy_mode, "scalp_9m_3m")

    def test_unknown_legacy_position_blocks_scalp_start_with_explicit_reason(self) -> None:
        engine = SMCAutoEngine(
            self.store, self.market_data, self.settings, self.service
        )
        engine.initialize()
        self.app.state.smc_auto_engine = engine
        position = PaperPosition(
            position_id="legacy-auto-position",
            symbol="XAUUSDm",
            side="buy",
            volume=Decimal("0.01"),
            entry_price=Decimal("2000.5"),
            stop_loss=Decimal("1990.0"),
            take_profit=Decimal("2020.0"),
            opened_at_msc=int(self.mt5.ticks["XAUUSDm"][-1].time_msc),
            margin_used=Decimal("10"),
        )
        self.store.open_position(position)
        with self.store._connection() as connection:
            connection.execute(
                "DELETE FROM paper_position_owners WHERE position_id = ?",
                (position.position_id,),
            )
            connection.commit()
        engine._history_ready = True
        engine._baseline_equity = self.service.current_equity()

        selected = self.client.post(
            "/api/paper/auto/strategy", json={"strategy_mode": "scalp_9m_3m"}
        )
        enabled = self.client.post(
            "/api/paper/auto/control", json={"action": "enable"}
        )
        self.mt5.set_quote("XAUUSDm", 2000.0, 2000.5)
        fresh_quote = self.market_data.get_latest_quote("XAUUSDm")
        engine._last_quote = fresh_quote
        engine._ready_scalp_action = (
            "buy",
            Decimal("1999.50"),
            Decimal("1.00"),
        )
        engine._try_scalp_entry(fresh_quote)
        status = self.client.get("/api/paper/auto/status")

        self.assertEqual(selected.status_code, 200, selected.text)
        self.assertIn(enabled.status_code, (200, 409), enabled.text)
        self.assertEqual(status.status_code, 200, status.text)
        self.assertEqual(status.json()["mode"], "blocked")
        self.assertEqual(
            status.json()["entry_block_reason"],
            "Another auto-managed position blocks a new scalp cycle.",
        )

    def test_auto_ui_control_endpoint_response_contains_saved_mode(self) -> None:
        engine = SMCAutoEngine(
            self.store, self.market_data, self.settings, self.service
        )
        engine.initialize()
        self.app.state.smc_auto_engine = engine

        response = self.client.post(
            "/api/paper/auto/control", json={"action": "enable"}
        )
        status = self.client.get("/api/paper/auto/status")

        self.assertEqual(response.status_code, 200, response.text)
        self.assertIn(response.json()["mode"], ("running", "blocked"))
        self.assertEqual(status.json()["mode"], response.json()["mode"])

    def test_watch_subscribes_selected_symbol(self) -> None:
        response = self.client.post("/api/paper/watch", json={"symbol": "EURUSD"})

        self.assertEqual(response.status_code, 200, response.text)
        self.assertEqual(response.json()["selected_symbol"], "EURUSD")
        self.assertIn("EURUSD", self.market_data.watchlist)

    def test_recover_restores_and_canonicalizes_persisted_symbol(self) -> None:
        self.store.save_selected_symbol("eurusd")
        service = paper_api.PaperTradingService(self.store, self.market_data)

        asyncio.run(service.recover())

        self.assertEqual(service.selected_symbol, "EURUSD")
        self.assertEqual(self.store.get_selected_symbol(), "EURUSD")

    def test_recover_persists_configured_symbol_when_no_selection_is_saved(self) -> None:
        service = paper_api.PaperTradingService(self.store, self.market_data)

        asyncio.run(service.recover())

        self.assertEqual(service.selected_symbol, "XAUUSDm")
        self.assertEqual(self.store.get_selected_symbol(), "XAUUSDm")

    def test_recover_falls_back_and_persists_when_saved_symbol_is_unsupported(self) -> None:
        self.store.save_selected_symbol("MISSING")
        service = paper_api.PaperTradingService(self.store, self.market_data)

        asyncio.run(service.recover())

        self.assertEqual(service.selected_symbol, "XAUUSDm")
        self.assertEqual(self.store.get_selected_symbol(), "XAUUSDm")

    def test_watch_schedules_history_warmup_without_waiting(self) -> None:
        engine = Mock()
        self.app.state.smc_auto_engine = engine

        response = self.client.post("/api/paper/watch", json={"symbol": "EURUSD"})

        self.assertEqual(response.status_code, 200, response.text)
        self.assertEqual(response.json()["selected_symbol"], "EURUSD")
        engine.on_symbol_changed.assert_called_once_with("EURUSD")
        engine.schedule_history_warmup.assert_called_once_with("EURUSD")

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
        store = PaperStore(Path(settings.paper_db_path))
        store.initialize()
        service = paper_api.PaperTradingService(store, market)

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
        store = PaperStore(Path(settings.paper_db_path))
        store.initialize()
        service = paper_api.PaperTradingService(store, market)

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
        self.assertEqual(self.store.get_selected_symbol(), "XauUsd.pro")

    def test_select_symbol_save_failure_keeps_previous_selection(self) -> None:
        with patch.object(
            self.store,
            "save_selected_symbol",
            side_effect=RuntimeError("database unavailable"),
        ):
            with self.assertRaisesRegex(RuntimeError, "database unavailable"):
                self.service.select_symbol("EURUSD")

        self.assertEqual(self.service.selected_symbol, "XAUUSDm")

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

        self.assertEqual(opened["symbol"], "XAUUSDm")
        self.assertEqual(opened["entry_price"], "2000.5")
        self.assertEqual(len(self.store.get_open_positions()), 1)
        self.assertIsNotNone(self.store.get_tick_cursor("XAUUSDm"))
        self.assertEqual(self.mt5.forbidden_calls, {
            "account_info": 0,
            "positions_get": 0,
            "order_send": 0,
        })

    def test_manual_close_uses_current_close_side_quote(self) -> None:
        opened = self.open_position()
        self.mt5.set_quote("XAUUSDm", 2010.0, 2010.5)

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
            symbol="XAUUSDm",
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
            symbol="XAUUSDm",
            side="buy",
            volume=Decimal("0.10"),
            entry_price=Decimal("2000.5"),
            stop_loss=Decimal("1990.0"),
            take_profit=Decimal("2020.0"),
            opened_at_msc=int(self.mt5.ticks["XAUUSDm"][0].time_msc) - 1_000,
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

    def test_auto_status_reports_off_and_block_reason(self) -> None:
        engine = SMCAutoEngine(
            self.store, self.market_data, self.settings, self.service
        )
        engine.initialize()
        self.app.state.smc_auto_engine = engine

        response = self.client.get("/api/paper/auto/status")

        self.assertEqual(response.status_code, 200, response.text)
        status = response.json()
        self.assertEqual(status["mode"], "off")
        self.assertEqual(status["symbol"], self.service.selected_symbol)
        self.assertIn("entry_block_reason", status)
        self.assertIn("setup_stage", status)
        self.assertIn("day_pnl", status)
        self.assertIn("daily_loss_limit", status)
        self.assertIn(status["history_state"], ("checking", "backfilling", "ready", "unavailable"))
        self.assertIn("history_attempt", status)
        self.assertIn("history_progress", status)
        self.assertIn("history_error", status)

    def test_auto_control_enable_pause_resume_and_disable(self) -> None:
        engine = SMCAutoEngine(
            self.store, self.market_data, self.settings, self.service
        )
        engine.initialize()
        self.app.state.smc_auto_engine = engine

        enabled = self.client.post(
            "/api/paper/auto/control", json={"action": "enable"}
        )
        paused = self.client.post(
            "/api/paper/auto/control", json={"action": "pause"}
        )
        resumed = self.client.post(
            "/api/paper/auto/control", json={"action": "resume"}
        )
        disabled = self.client.post(
            "/api/paper/auto/control", json={"action": "disable"}
        )

        self.assertEqual(enabled.status_code, 200, enabled.text)
        self.assertIn(enabled.json()["mode"], ("running", "blocked"))
        self.assertEqual(paused.status_code, 200, paused.text)
        self.assertEqual(paused.json()["mode"], "paused")
        self.assertEqual(resumed.status_code, 200, resumed.text)
        self.assertIn(resumed.json()["mode"], ("running", "blocked"))
        self.assertEqual(disabled.status_code, 200, disabled.text)
        self.assertEqual(disabled.json()["mode"], "off")
        self.assertFalse(self.store.get_auto_state().enabled)

    def test_auto_control_returns_validation_or_runtime_errors(self) -> None:
        engine = SMCAutoEngine(
            self.store, self.market_data, self.settings, self.service
        )
        engine.initialize()
        self.app.state.smc_auto_engine = engine

        invalid = self.client.post(
            "/api/paper/auto/control", json={"action": "launch"}
        )
        with patch.object(engine, "set_enabled", side_effect=RuntimeError("boom")):
            runtime = self.client.post(
                "/api/paper/auto/control", json={"action": "enable"}
            )

        self.assertEqual(invalid.status_code, 422)
        self.assertEqual(runtime.status_code, 500)
        self.assertIn("boom", runtime.json()["detail"])

    def test_auto_executor_sizes_position_at_two_percent_risk(self) -> None:
        position = self.service.open_position_with_risk(
            "XAUUSDm",
            "buy",
            Decimal("1999.00"),
            Decimal("2020.00"),
        )

        self.assertEqual(position.volume, Decimal("0.06"))
        risk = (position.entry_price - position.stop_loss) * Decimal("100") * position.volume
        self.assertLessEqual(risk, Decimal("10"))
        self.assertEqual(self.store.get_open_positions(), [position])

    def test_auto_executor_reuses_symbol_freshness_and_margin_validation(self) -> None:
        with patch.object(self.market_data, "get_quote_age_seconds", return_value=6.0):
            with self.assertRaises(TradingUnavailableError):
                self.service.open_position_with_risk(
                    "XAUUSDm",
                    "buy",
                    Decimal("1999.00"),
                    Decimal("2020.00"),
                )
        self.assertEqual(self.store.get_open_positions(), [])

        with patch.object(self.service, "current_equity", return_value=Decimal("1000000")):
            with self.assertRaisesRegex(Exception, "margin"):
                self.service.open_position_with_risk(
                    "XAUUSDm",
                    "buy",
                    Decimal("1999.00"),
                    Decimal("2020.00"),
                )
        self.assertEqual(self.store.get_open_positions(), [])

    def test_daily_loss_blocks_manual_preview_and_open(self) -> None:
        from datetime import datetime
        from zoneinfo import ZoneInfo

        today = datetime.now(ZoneInfo("Asia/Ho_Chi_Minh")).date().isoformat()
        self.store.save_auto_state(
            PaperAutoState(False, None, today, Decimal("500"))
        )
        with patch.object(self.service, "current_equity", return_value=Decimal("490")):
            preview = self.client.post("/api/paper/preview", json=self.order_payload())
            opened = self.client.post("/api/paper/positions", json=self.order_payload())

        self.assertEqual(preview.status_code, 400)
        self.assertIn("Daily loss limit", preview.json()["detail"])
        self.assertEqual(opened.status_code, 400)
        self.assertIn("Daily loss limit", opened.json()["detail"])
        self.assertEqual(self.store.get_open_positions(), [])

    def test_unverified_daily_baseline_blocks_new_entries(self) -> None:
        with patch.object(
            self.service,
            "equity_at",
            side_effect=TradingUnavailableError("history unavailable"),
        ):
            preview = self.client.post("/api/paper/preview", json=self.order_payload())
            opened = self.client.post("/api/paper/positions", json=self.order_payload())

        self.assertEqual(preview.status_code, 503)
        self.assertIn("history unavailable", preview.json()["detail"])
        self.assertEqual(opened.status_code, 503)
        self.assertIn("history unavailable", opened.json()["detail"])
        self.assertEqual(self.store.get_open_positions(), [])

    def test_lifespan_feeds_ticks_to_paper_exits_before_auto_entry(self) -> None:
        calls: list[str] = []
        engine = SimpleNamespace(process_tick=lambda _quote: calls.append("auto"))
        service = SimpleNamespace(process_tick=lambda _quote: calls.append("paper"))
        quote = Quote(
            symbol="XAUUSDm",
            time_msc=1,
            bid=Decimal("2000"),
            ask=Decimal("2000.5"),
            cursor='{"time_msc":1}',
        )

        main._process_market_tick(service, engine, quote)

        self.assertEqual(calls, ["paper", "auto"])

    def test_auto_mode_restores_but_waits_for_recovery(self) -> None:
        from datetime import datetime
        from zoneinfo import ZoneInfo

        today = datetime.now(ZoneInfo("Asia/Ho_Chi_Minh")).date().isoformat()
        self.store.save_auto_state(
            PaperAutoState(True, None, today, Decimal("500"))
        )
        engine = SMCAutoEngine(
            self.store, self.market_data, self.settings, self.service
        )
        engine.initialize()

        self.assertTrue(engine._enabled)
        self.assertEqual(engine.status().mode, "blocked")
        self.assertIsNotNone(engine.status().entry_block_reason)

    def test_equity_at_reports_history_read_failures_as_trading_errors(self) -> None:
        opened_at = int(time.time() * 1000) - 1_000
        self.store.open_position(
            PaperPosition(
                position_id="historical-position",
                symbol="XAUUSDm",
                side="buy",
                volume=Decimal("0.10"),
                entry_price=Decimal("2000.5"),
                stop_loss=Decimal("1990"),
                take_profit=Decimal("2020"),
                opened_at_msc=opened_at,
                margin_used=Decimal("100.025"),
            )
        )

        with patch.object(
            paper_api.ParquetTickStore,
            "load_range_sync",
            side_effect=OSError("parquet unavailable"),
        ):
            with self.assertRaises(TradingUnavailableError):
                self.service.equity_at(int(time.time() * 1000))

    def test_selecting_symbol_notifies_auto_engine_only_after_success(self) -> None:
        on_symbol_changed = Mock()
        schedule_history_warmup = Mock()
        self.app.state.smc_auto_engine = SimpleNamespace(
            on_symbol_changed=on_symbol_changed,
            schedule_history_warmup=schedule_history_warmup,
        )

        selected = self.client.post("/api/paper/watch", json={"symbol": "EURUSD"})
        invalid = self.client.post("/api/paper/watch", json={"symbol": "MISSING"})

        self.assertEqual(selected.status_code, 200)
        self.assertEqual(invalid.status_code, 400)
        on_symbol_changed.assert_called_once_with("EURUSD")
        schedule_history_warmup.assert_called_once_with("EURUSD")


    def test_scalp_cycle_and_dca_share_the_two_percent_risk_budget(self) -> None:
        cycle, first = self.service.open_scalp_cycle_with_risk(
            "XAUUSDm", "buy", Decimal("1999.50"), Decimal("1.00")
        )
        first_risk = (first.entry_price - cycle.stop_loss) * Decimal("100") * first.volume
        self.assertEqual(cycle.initial_equity, Decimal("500"))
        self.assertEqual(cycle.risk_budget, Decimal("10.00"))
        self.assertLessEqual(first_risk, cycle.risk_budget)

        self.mt5.set_quote("XAUUSDm", 1999.70, 1999.80)
        added = self.service.add_scalp_cycle_position_with_risk(cycle.cycle_id)
        remaining_before_add = cycle.risk_budget - first_risk
        added_risk = (added.entry_price - cycle.stop_loss) * Decimal("100") * added.volume
        self.assertLessEqual(added_risk, remaining_before_add)
        self.assertLessEqual(first_risk + added_risk, cycle.risk_budget)
        self.assertEqual(self.store.get_active_scalp_cycle().fill_count, 2)
        positions = self.store.get_scalp_cycle_positions(cycle.cycle_id)
        weighted_average = sum(
            (position.entry_price * position.volume for position in positions), Decimal("0")
        ) / sum((position.volume for position in positions), Decimal("0"))
        self.assertEqual(
            {position.take_profit for position in positions},
            {weighted_average + Decimal("0.50")},
        )
        status = self.service.status()["scalp_cycle"]
        self.assertEqual(Decimal(status["risk_budget"]), cycle.risk_budget)
        self.assertLessEqual(Decimal(status["planned_loss_to_stop"]), cycle.risk_budget)
        self.assertIsNone(status["actual_realized_pnl"])

    def test_scalp_dca_rejects_minimum_volume_above_remaining_risk(self) -> None:
        from app.paper_store import PaperScalpCycle

        opened_at = int(time.time() * 1000)
        position = PaperPosition(
            position_id="risk-exhausted-cycle-leg",
            symbol="XAUUSDm",
            side="buy",
            volume=Decimal("0.10"),
            entry_price=Decimal("2000.50"),
            stop_loss=Decimal("1999.50"),
            take_profit=Decimal("2010.50"),
            opened_at_msc=opened_at,
            margin_used=Decimal("100.025"),
        )
        cycle = PaperScalpCycle(
            cycle_id="risk-exhausted-cycle",
            symbol="XAUUSDm",
            side="buy",
            stop_loss=Decimal("1999.50"),
            frozen_atr=Decimal("1.00"),
            initial_equity=Decimal("500"),
            risk_budget=Decimal("10"),
            take_profit=Decimal("2010.50"),
            fill_count=1,
            opened_at_msc=opened_at,
            status="active",
        )
        self.store.open_scalp_cycle(cycle, position, cursor="cycle-cursor")

        self.mt5.set_quote("XAUUSDm", 2000.30, 2000.40)
        with self.assertRaisesRegex(PaperTradingError, "Risk budget|risk"):
            self.service.add_scalp_cycle_position_with_risk(cycle.cycle_id)

        self.assertEqual(self.store.get_open_positions(), [position])
        self.assertEqual(self.store.get_active_scalp_cycle(), cycle)

    def test_manual_positions_are_not_cycle_risk_and_smc_fills_are_tagged(self) -> None:
        manual = self.open_position()
        self.assertEqual(self.store.get_position_origin(manual["position_id"]), "manual")
        equity_at_cycle_start = self.service.current_equity()
        cycle, _position = self.service.open_scalp_cycle_with_risk(
            "XAUUSDm", "buy", Decimal("1999.50"), Decimal("1.00")
        )
        self.assertEqual(cycle.initial_equity, equity_at_cycle_start)
        self.assertEqual(cycle.risk_budget, equity_at_cycle_start * Decimal("0.02"))
        scalp_ids = {
            position.position_id
            for position in self.store.get_open_positions()
            if self.store.get_position_origin(position.position_id) == "auto_scalp"
        }
        self.assertNotIn(manual["position_id"], scalp_ids)
        cycle_risk = sum(
            (
                (position.entry_price - cycle.stop_loss) * Decimal("100") * position.volume
                for position in self.store.get_scalp_cycle_positions(cycle.cycle_id)
            ),
            Decimal("0"),
        )
        self.assertLessEqual(cycle_risk, cycle.risk_budget)

    def test_smc_risk_fills_are_tagged_auto_smc(self) -> None:
        position = self.service.open_position_with_risk(
            "XAUUSDm", "buy", Decimal("1999.00"), Decimal("2020.00")
        )
        self.assertEqual(self.store.get_position_origin(position.position_id), "auto_smc")

    def test_scalp_dca_atomically_prices_fill_and_updated_tp_from_one_quote(self) -> None:
        cycle, first = self.service.open_scalp_cycle_with_risk(
            "XAUUSDm", "buy", Decimal("1999.00"), Decimal("1.00")
        )
        self.mt5.set_quote("XAUUSDm", 1999.2, 1999.7)
        execution_quote = self.service._fresh_quote("XAUUSDm")
        with patch.object(self.service, "_fresh_quote", wraps=self.service._fresh_quote) as fresh_quote:
            added = self.service.add_scalp_cycle_position_with_risk(cycle.cycle_id)

        self.assertEqual(fresh_quote.call_count, 1)
        positions = self.store.get_scalp_cycle_positions(cycle.cycle_id)
        weighted_average = sum(
            (position.entry_price * position.volume for position in positions), Decimal("0")
        ) / sum((position.volume for position in positions), Decimal("0"))
        expected_tp = paper_api._scalp_take_profit(
            cycle.side,
            weighted_average,
            cycle.frozen_atr,
            execution_quote,
            self.service._get_supported_spec(cycle.symbol),
        )
        self.assertEqual(added.entry_price, execution_quote.ask)
        self.assertEqual(added.take_profit, expected_tp)
        self.assertEqual(
            {position.take_profit for position in positions}, {expected_tp}
        )
        self.assertEqual(self.store.get_active_scalp_cycle().take_profit, expected_tp)
        self.assertEqual(len(positions), 2)
        self.assertEqual(positions[0].position_id, first.position_id)
        self.assertEqual(positions[0].take_profit, expected_tp)

    def test_scalp_cycle_add_preview_uses_remaining_risk_without_mutating_cycle(self) -> None:
        cycle, first = self.service.open_scalp_cycle_with_risk(
            "XAUUSDm", "buy", Decimal("1999.00"), Decimal("1.00")
        )

        entry, volume = self.service.preview_scalp_cycle_add_with_risk(cycle.cycle_id)

        self.assertEqual(entry, first.entry_price)
        self.assertGreater(volume, Decimal("0"))
        self.assertEqual(self.store.get_scalp_cycle_positions(cycle.cycle_id), [first])
        self.assertEqual(self.store.get_active_scalp_cycle().fill_count, 1)


    def test_scalp_cycle_add_preview_accepts_adverse_price_beyond_old_tp(self) -> None:
        cycle, _first = self.service.open_scalp_cycle_with_risk(
            "XAUUSDm", "buy", Decimal("1999.00"), Decimal("1.00")
        )
        self.mt5.set_quote("XAUUSDm", 2001.8, 2002.3)

        entry, volume = self.service.preview_scalp_cycle_add_with_risk(cycle.cycle_id)

        self.assertEqual(entry, Decimal("2002.3"))
        self.assertGreater(volume, Decimal("0"))

    def test_scalp_cycle_tp_uses_frozen_atr_current_spread_and_average_entry(self) -> None:
        cycle, _first = self.service.open_scalp_cycle_with_risk(
            "XAUUSDm", "buy", Decimal("1999.00"), Decimal("1.00")
        )

        target = self.service.scalp_cycle_take_profit(cycle.cycle_id, Decimal("2001.00"))

        self.assertEqual(target, Decimal("2002.00"))


    def test_initial_cycle_can_use_full_budget_when_minimum_exceeds_first_fill_share(self) -> None:
        cycle, position = self.service.open_scalp_cycle_with_risk(
            "XAUUSDm", "buy", Decimal("1997.50"), Decimal("1.00")
        )
        actual_risk = (
            (position.entry_price - cycle.stop_loss) * Decimal("100") * position.volume
        )

        self.assertEqual(position.volume, Decimal("0.03"))
        self.assertLessEqual(actual_risk, cycle.risk_budget)
        self.assertGreater(actual_risk, cycle.risk_budget / Decimal("4"))

    def test_scalp_risk_size_converts_profit_currency_and_rounds_volume_down(self) -> None:
        self.service.select_symbol("USDJPY")
        cycle, position = self.service.open_scalp_cycle_with_risk(
            "USDJPY", "buy", Decimal("149.00"), Decimal("1.00")
        )
        quote = self.service._fresh_quote("USDJPY")
        profit_to_usd = self.service._currency_to_usd("JPY", quote.time_msc, live=True)
        planned_risk = (
            (position.entry_price - cycle.stop_loss)
            * position.volume
            * self.service._get_supported_spec("USDJPY").contract_size
            * profit_to_usd
        )

        self.assertEqual(position.volume, Decimal("3.71"))
        self.assertEqual(cycle.risk_budget, Decimal("10"))
        self.assertLessEqual(planned_risk, cycle.risk_budget / Decimal("4"))
        self.assertEqual(position.volume % Decimal("0.01"), Decimal("0"))

    def test_manual_close_of_scalp_leg_closes_entire_cycle_once(self) -> None:
        cycle, first = self.service.open_scalp_cycle_with_risk(
            "XAUUSDm", "buy", Decimal("1999.50"), Decimal("1.00")
        )
        self.mt5.set_quote("XAUUSDm", 1999.70, 1999.80)
        second = self.service.add_scalp_cycle_position_with_risk(cycle.cycle_id)
        self.mt5.set_quote("XAUUSDm", 2001.0, 2001.5)

        closed = self.client.post(f"/api/paper/positions/{first.position_id}/close")

        self.assertEqual(closed.status_code, 200, closed.text)
        trades = self.store.get_history()
        self.assertEqual({trade.position.position_id for trade in trades}, {first.position_id, second.position_id})
        self.assertEqual({trade.reason for trade in trades}, {"manual"})
        self.assertIsNone(self.store.get_active_scalp_cycle())
        self.assertEqual(self.store.get_open_positions(), [])
        self.assertEqual(self.store.get_account().balance, Decimal("500") + sum(t.realized_pnl for t in trades))
        with self.assertRaises(PaperTradingError):
            self.service.add_scalp_cycle_position_with_risk(cycle.cycle_id)

    def test_cycle_stop_gap_records_actual_realized_loss_separately_from_budget(self) -> None:
        cycle, first = self.service.open_scalp_cycle_with_risk(
            "XAUUSDm", "buy", Decimal("1999.50"), Decimal("1.00")
        )
        self.mt5.set_quote("XAUUSDm", 1999.70, 1999.80)
        second = self.service.add_scalp_cycle_position_with_risk(cycle.cycle_id)
        gap_quote = Quote(
            symbol="XAUUSDm",
            time_msc=int(time.time() * 1000) + 10,
            bid=Decimal("1990.00"),
            ask=Decimal("1990.50"),
            cursor="gap-through-stop",
        )

        self.service.process_tick(gap_quote)

        trades = self.store.get_history()
        self.assertEqual({trade.position.position_id for trade in trades}, {first.position_id, second.position_id})
        self.assertEqual({trade.reason for trade in trades}, {"stop_loss"})
        actual_realized_pnl = sum(trade.realized_pnl for trade in trades)
        self.assertLess(actual_realized_pnl, -cycle.risk_budget)
        with self.store._connection() as connection:
            stored_cycle = connection.execute(
                "SELECT risk_budget, realized_pnl FROM paper_auto_cycles WHERE cycle_id = ?",
                (cycle.cycle_id,),
            ).fetchone()
        self.assertEqual(Decimal(stored_cycle["risk_budget"]), cycle.risk_budget)
        self.assertEqual(Decimal(stored_cycle["realized_pnl"]), actual_realized_pnl)
        status = self.service.status()["scalp_cycle"]
        self.assertEqual(Decimal(status["risk_budget"]), cycle.risk_budget)
        self.assertEqual(Decimal(status["actual_realized_pnl"]), actual_realized_pnl)
        self.assertNotEqual(status["risk_budget"], status["actual_realized_pnl"])
        self.assertEqual(self.store.get_account().balance, Decimal("500") + actual_realized_pnl)

    def test_manual_order_defaults_sl_tp_to_plus_minus_ten_from_current_price(self) -> None:
        self.mt5.set_quote("XAUUSDm", 2000.00, 2000.50)

        buy_preview = self.client.post(
            "/api/paper/preview",
            json={"symbol": "XAUUSDm", "side": "buy", "volume": "0.01"},
        )
        self.assertEqual(buy_preview.status_code, 200, buy_preview.text)
        self.assertEqual(Decimal(buy_preview.json()["entry_price"]), Decimal("2000.50"))
        self.assertEqual(Decimal(buy_preview.json()["stop_loss"]), Decimal("1990.50"))
        self.assertEqual(Decimal(buy_preview.json()["take_profit"]), Decimal("2010.50"))

        buy_open = self.client.post(
            "/api/paper/positions",
            json={"symbol": "XAUUSDm", "side": "buy", "volume": "0.01", "stop_loss": "", "take_profit": ""},
        )
        self.assertEqual(buy_open.status_code, 201, buy_open.text)
        self.assertEqual(Decimal(buy_open.json()["entry_price"]), Decimal("2000.50"))
        self.assertEqual(Decimal(buy_open.json()["stop_loss"]), Decimal("1990.50"))
        self.assertEqual(Decimal(buy_open.json()["take_profit"]), Decimal("2010.50"))

        closed = self.client.post(f"/api/paper/positions/{buy_open.json()['position_id']}/close")
        self.assertEqual(closed.status_code, 200, closed.text)

        sell_open = self.client.post(
            "/api/paper/positions",
            json={"symbol": "XAUUSDm", "side": "sell", "volume": "0.01"},
        )
        self.assertEqual(sell_open.status_code, 201, sell_open.text)
        self.assertEqual(Decimal(sell_open.json()["entry_price"]), Decimal("2000.00"))
        self.assertEqual(Decimal(sell_open.json()["stop_loss"]), Decimal("2010.00"))
        self.assertEqual(Decimal(sell_open.json()["take_profit"]), Decimal("1990.00"))


if __name__ == "__main__":
    unittest.main()

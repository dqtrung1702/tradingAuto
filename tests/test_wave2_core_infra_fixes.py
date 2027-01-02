from __future__ import annotations

import json
import os
import sqlite3
import tempfile
import time
import unittest
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import numpy as np
import pandas as pd

import app.tuning_journal as tuning_journal
from app import notifier
from app.boss_flow import BossFlowManager
from app.config import Settings
from app.config_ledger import append_config_ledger_entry, read_config_ledger, reconstruct_pit_config_at_msc
from app.configs.risk_profiles import resolve_dynamic_sl_tp_bounds
from app.configs.strategy_constants import BUILDER_VERSION, TIMEFRAME_PRESETS
from app.configs.symbol_specs import CENT_SYMBOL_SPECS, normalize_closed_trade_pnl
from app.execution_mode import collect_runtime_flow_modes
from app.experimental_flows import ExperimentalFlowConfig, ExperimentalFlowManager, ExperimentalFlowRunner
from app.indicators import adx, atr, ema, rsi, wilder_rsi
from app.live_trading import MAX_QUOTE_AGE_SECONDS, LiveMT5TradingService
from app.main import _restart_uvicorn_process, _run_htf_ohlcv_sync_cycle
from app.ohlcv_store import ParquetOHLCVStore
from app.paper_api import (
    PaperTradingService,
    TradingUnavailableError,
    _default_manual_sl_tp,
    get_current_session_checkpoint,
)
from app.paper_store import PaperAutoState, PaperStore
from app.paper_trading import (
    PaperPosition,
    PaperTrade,
    PaperTradingError,
    Quote,
    SymbolSpec,
)
from app.parquet_store import ParquetTickStore
from app.routine_state import discover_peer_flows_readonly, load_closed_trades_readonly
from app.smc_risk import classify_close_outcome
from app.smc_strategy import SMCZone, check_silver_bullet_killzone
from app.trading_report import build_symbol_trading_report
from app.vector_core.feature_bank import vector_adx, vector_atr, vector_ema, vector_wilder_rsi
from app.vector_core.market_tensor import (
    VECTOR_MMAP_ENV_VAR,
    MmapBundle,
    PriceStreamTensor,
    cleanup_stale_mmap_dirs,
)
from tests.flow_test_support import create_isolated_experimental_flow_manager
from scripts.backtest_live_parity import (
    SymbolPriceStream,
    _resolve_db_carry_sl_cooldowns,
    _snap_dec,
)


def _make_spec(symbol: str) -> SymbolSpec:
    raw = CENT_SYMBOL_SPECS[symbol]
    return SymbolSpec(
        symbol=raw["name"],
        digits=int(raw["digits"]),
        tick_size=Decimal(str(raw["trade_tick_size"])),
        volume_min=Decimal(str(raw["volume_min"])),
        volume_max=Decimal(str(raw["volume_max"])),
        volume_step=Decimal(str(raw["volume_step"])),
        contract_size=Decimal(str(raw["trade_contract_size"])),
        currency_base=str(raw["currency_base"]),
        currency_profit=str(raw["currency_profit"]),
        currency_margin=str(raw["currency_margin"]),
        trade_calc_mode=int(raw.get("trade_calc_mode", 0)),
    )


class Wave2CoreInfraFixesTests(unittest.TestCase):
    def test_builder_version_and_timeframe_presets(self) -> None:
        self.assertEqual(BUILDER_VERSION, 33)
        self.assertIn("3m_9m_45m", TIMEFRAME_PRESETS)
        self.assertIn("15m_1h_2h", TIMEFRAME_PRESETS)
        self.assertIn("30m_1h_4h", TIMEFRAME_PRESETS)

    def test_blocker01_legacy_usc_migration_and_offline_restart(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            iso_db = Path(tmp) / "b2_paper.sqlite3"
            conn = sqlite3.connect(iso_db)
            conn.execute(
                "CREATE TABLE paper_account ("
                "id INTEGER PRIMARY KEY CHECK (id = 1), "
                "balance TEXT NOT NULL, "
                "leverage TEXT NOT NULL)"
            )
            conn.execute(
                "INSERT INTO paper_account (id, balance, leverage) VALUES (1, '5331.40', '200')"
            )
            conn.commit()
            conn.close()

            store = PaperStore(iso_db)
            store.initialize(Decimal("40.00"))
            acct = store.get_account()
            self.assertEqual(acct.currency, "USC")

            md_offline = SimpleNamespace(
                connected=False,
                settings=SimpleNamespace(symbol="BTCUSDc", parquet_dir=str(Path(tmp) / "ticks"), ohlcv_dir=str(Path(tmp) / "ohlcv")),
            )
            svc = PaperTradingService(
                store=store,
                market_data=md_offline,
                isolated_paper_label="B2",
            )
            self.assertEqual(svc.account_currency, "USC")

            spec_btc = _make_spec("BTCUSDc")
            q = Quote(
                symbol="BTCUSDc",
                time_msc=1700000100000,
                bid=Decimal("90000.00"),
                ask=Decimal("90010.00"),
                cursor='{"time_msc":1700000100000}',
            )
            md_online = SimpleNamespace(
                connected=True,
                settings=md_offline.settings,
                get_symbols=lambda: [spec_btc],
                list_symbols_sync=lambda: [spec_btc],
                get_symbol_spec_sync=lambda sym: spec_btc,
                get_latest_quote=lambda sym: q,
                get_quote_age_seconds=lambda sym: 0.5,
            )
            svc.market_data = md_online
            svc._specs = {"btcusdc": spec_btc}
            svc.recovery_complete = True
            svc.bypass_daily_loss = True
            pos = svc.open_position_with_risk(
                symbol="BTCUSDc",
                side="buy",
                stop_loss=Decimal("89010.00"),
                take_profit=Decimal("92010.00"),
                origin="auto_b2",
            )
            self.assertLessEqual(float(pos.volume), 0.10)

            q_tp = Quote(
                symbol="BTCUSDc",
                time_msc=1700000200000,
                bid=Decimal("92050.00"),
                ask=Decimal("92060.00"),
                cursor='{"time_msc":1700000200000}',
            )
            with patch.object(svc, "_notify_position_closed"):
                svc.process_tick(q_tp)
            c_check = sqlite3.connect(iso_db)
            row = c_check.execute("SELECT pnl_currency FROM closed_trades LIMIT 1").fetchone()
            c_check.close()
            self.assertIsNotNone(row)
            self.assertEqual(row[0], "USC")

    def test_blocker01_mixed_pnl_normalization_across_readers(self) -> None:
        usd1, usc1, ccy1 = normalize_closed_trade_pnl(
            Decimal("42.50"),
            pnl_currency="USC",
            symbol="XAUUSDc",
            entry_price=Decimal("2600.00"),
            exit_price=Decimal("2604.25"),
            volume=Decimal("0.01"),
            is_isolated_paper=True,
        )
        self.assertEqual(ccy1, "USC")
        self.assertAlmostEqual(float(usd1), 0.425, places=4)
        self.assertAlmostEqual(float(usc1), 42.5, places=2)

        usd_leg_usc, _, ccy_leg_usc = normalize_closed_trade_pnl(
            Decimal("-85.00"),
            pnl_currency=None,
            symbol="BTCUSDc",
            entry_price=Decimal("90000.00"),
            exit_price=Decimal("89150.00"),
            volume=Decimal("0.01"),
            is_isolated_paper=True,
        )
        self.assertEqual(ccy_leg_usc, "USC")
        self.assertAlmostEqual(float(usd_leg_usc), -0.85, places=4)

        usd_jpy_usc, _, ccy_jpy = normalize_closed_trade_pnl(
            Decimal("50.00"),
            pnl_currency=None,
            symbol="USDJPYc",
            entry_price=Decimal("150.000"),
            exit_price=Decimal("150.075"),
            volume=Decimal("0.01"),
            is_isolated_paper=True,
        )
        self.assertEqual(ccy_jpy, "USC")
        self.assertAlmostEqual(float(usd_jpy_usc), 0.50, places=3)

        usd_leg_usd, _, ccy_leg_usd = normalize_closed_trade_pnl(
            Decimal("-0.85"),
            pnl_currency=None,
            symbol="BTCUSDc",
            entry_price=Decimal("90000.00"),
            exit_price=Decimal("89150.00"),
            volume=Decimal("0.01"),
            is_isolated_paper=True,
        )
        self.assertEqual(ccy_leg_usd, "USD")
        self.assertAlmostEqual(float(usd_leg_usd), -0.85, places=4)

        with tempfile.TemporaryDirectory() as tmp:
            db_p = Path(tmp) / "btc_b2_paper_trading.sqlite3"
            st = PaperStore(db_p)
            st.initialize(Decimal("5000.00"), currency="USC")
            now_ms = int(datetime.now(timezone.utc).timestamp() * 1000)
            p1 = PaperPosition(
                position_id="p_usc_1",
                symbol="BTCUSDc",
                side="buy",
                volume=Decimal("0.01"),
                entry_price=Decimal("90000.00"),
                stop_loss=Decimal("89000.00"),
                take_profit=Decimal("92000.00"),
                opened_at_msc=now_ms - 60000,
                margin_used=Decimal("4.50"),
            )
            st.open_position(p1, cursor="{}", origin="auto_b2")
            st.close_position(
                "p_usc_1",
                PaperTrade(
                    position=p1,
                    exit_price=Decimal("91000.00"),
                    closed_at_msc=now_ms - 30000,
                    reason="take_profit",
                    realized_pnl=Decimal("100.00"),
                ),
                pnl_currency="USC",
            )

            trades = load_closed_trades_readonly(db_p, cutoff_msc=0)
            self.assertEqual(len(trades), 1)
            self.assertAlmostEqual(trades[0]["pnl_usd"], 1.00, places=4)
            self.assertAlmostEqual(trades[0]["pnl_usc"], 100.00, places=2)

            rep = build_symbol_trading_report("BTCUSDc", period="7d", data_dir=Path(tmp))
            self.assertAlmostEqual(float(rep["paper_summary"]["net_pnl"]), 1.00, places=3)

            trade_obj = SimpleNamespace(
                position=p1,
                exit_price=Decimal("91000.00"),
                realized_pnl=Decimal("100.00"),
                pnl_currency="USC",
                reason="take_profit",
                closed_at_msc=now_ms - 30000,
            )
            msg = notifier.format_position_closed_message(
                trade_obj,
                origin="paper_B2_BTCUSDC",
                pnl_currency="USC",
            )
            self.assertIn("+$1.00", msg)

    def test_blocker02_stale_quote_and_disconnected_fail_closed(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            store = PaperStore(Path(tmp) / "live.sqlite3")
            store.initialize(Decimal("40.00"))
            spec_xau = _make_spec("XAUUSDc")
            q = Quote(
                symbol="XAUUSDc",
                time_msc=int(time.time() * 1000),
                bid=Decimal("2650.00"),
                ask=Decimal("2650.20"),
                cursor="{}",
            )
            stale_state = {"connected": False, "age": 1.0}

            class _FakeMD:
                settings = SimpleNamespace(symbol="XAUUSDc", parquet_dir=str(Path(tmp) / "ticks"), ohlcv_dir=str(Path(tmp) / "ohlcv"))

                @property
                def connected(self) -> bool:
                    return bool(stale_state["connected"])

                def get_latest_quote(self, sym: str) -> Quote:
                    return q

                def get_quote_age_seconds(self, sym: str) -> float:
                    return float(stale_state["age"])

                def get_symbols(self) -> list[SymbolSpec]:
                    return [spec_xau]

                def get_symbol_spec_sync(self, sym: str) -> SymbolSpec:
                    return spec_xau

                def list_symbols_sync(self) -> list[SymbolSpec]:
                    return [spec_xau]

            md = _FakeMD()
            settings = Settings(paper_db_path=str(Path(tmp) / "live.sqlite3"))
            live_svc = LiveMT5TradingService(market_data=md, settings=settings, store=store)
            live_svc._initialized = True
            with self.assertRaises((PaperTradingError, TradingUnavailableError)):
                live_svc.open_position_with_risk(
                    symbol="XAUUSDc",
                    side="buy",
                    stop_loss=Decimal("2645.00"),
                    take_profit=Decimal("2660.00"),
                )

            stale_state["connected"] = True
            stale_state["age"] = float(MAX_QUOTE_AGE_SECONDS) + 5.0
            with self.assertRaises((PaperTradingError, TradingUnavailableError)):
                live_svc.open_position(
                    symbol="XAUUSDc",
                    side="buy",
                    volume=Decimal("0.01"),
                    stop_loss=Decimal("2645.00"),
                    take_profit=Decimal("2660.00"),
                )

            boss = BossFlowManager(
                settings=settings,
                market_data=md,
                data_dir=Path(tmp) / "boss_data",
            )
            boss._config["execute_entries"] = True
            boss._config["live_mode"] = False
            boss.service.open_position_with_risk = MagicMock()
            with patch("app.liquidity_context.check_news_blackout", return_value=None):
                res_stale = boss._execute_boss_entry(
                    payload={
                        "symbol": "XAUUSDc",
                        "as_of": int(time.time() * 1000),
                        "current_price": {"bid": 2650.0, "ask": 2650.2, "round_trip_cost": 0.2},
                    },
                    review={
                        "decision": "ENTER_NOW",
                        "total_score": 85,
                        "setup": {
                            "side": "buy",
                            "stop_loss": 2645.00,
                            "take_profit": 2660.00,
                        },
                    },
                )
            self.assertFalse(res_stale["executed"])
            self.assertIn("stale", res_stale["reason"].lower())
            boss.service.open_position_with_risk.assert_not_called()

            stale_state["connected"] = False
            with patch("app.liquidity_context.check_news_blackout", return_value=None):
                res_disc = boss._execute_boss_entry(
                    payload={
                        "symbol": "XAUUSDc",
                        "as_of": int(time.time() * 1000),
                        "current_price": {"bid": 2650.0, "ask": 2650.2, "round_trip_cost": 0.2},
                    },
                    review={
                        "decision": "ENTER_NOW",
                        "total_score": 85,
                        "setup": {
                            "side": "buy",
                            "stop_loss": 2645.00,
                            "take_profit": 2660.00,
                        },
                    },
                )
            self.assertFalse(res_disc["executed"])
            self.assertIn("disconnected", res_disc["reason"].lower())

    def test_blocker03_shared_paper_registry_singleton(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            x1_db = Path(tmp) / "x1_paper.sqlite3"
            seed_json = Path(tmp) / "flows_seed.json"
            seed_json.write_text(
                json.dumps(
                    {
                        "X1": {
                            "flow_id": "X1",
                            "name": "Gold Core 1",
                            "symbol": "XAUUSDc",
                            "poi_kind": "smc_poi_stack",
                            "trigger_tf": "5min",
                            "setup_tf": "15min",
                            "macro_tf": "1h",
                            "db_path": str(x1_db),
                            "enabled": True,
                            "live_mode": False,
                        }
                    }
                ),
                encoding="utf-8",
            )
            pre_store = PaperStore(x1_db)
            pre_store.initialize(Decimal("40.00"))
            md_stub = SimpleNamespace(
                connected=False,
                settings=SimpleNamespace(symbol="XAUUSDc", parquet_dir=str(Path(tmp) / "ticks"), ohlcv_dir=str(Path(tmp) / "ohlcv")),
            )
            pre_svc = PaperTradingService(
                store=pre_store,
                market_data=md_stub,
                isolated_paper_label="X1",
            )
            shared_reg: dict[str, tuple[PaperStore, PaperTradingService]] = {
                str(x1_db.resolve()): (pre_store, pre_svc)
            }
            mgr = create_isolated_experimental_flow_manager(
                Path(tmp),
                ExperimentalFlowManager,
                market_data=md_stub,
                settings=Settings(paper_db_path=str(Path(tmp) / "paper_trading.sqlite3")),
                config_path=seed_json,
                shared_paper_registry=shared_reg,
            )
            runner = mgr.runners["X1"]
            self.assertIs(runner.service, pre_svc)
            self.assertIs(runner.store, pre_store)
            self.assertIs(getattr(pre_svc, "_owner_runner", None), runner)

            seen_ids: set[int] = set()
            calls = 0

            def _fake_tick(q: Quote) -> list:
                nonlocal calls
                calls += 1
                return []

            pre_svc.process_tick = _fake_tick
            q = Quote(symbol="XAUUSDc", time_msc=1700000000000, bid=Decimal("2650.0"), ask=Decimal("2650.2"), cursor="{}")
            for s in (pre_svc,):
                seen_ids.add(id(s))
                s.process_tick(q)
            mgr.process_tick(q, seen_service_ids=seen_ids)
            self.assertEqual(calls, 1)

    def test_blocker04_paper_daily_loss_fraction_and_flow_daily_stop_3r(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            db_p = Path(tmp) / "x1_paper.sqlite3"
            store = PaperStore(db_p)
            store.initialize(Decimal("100.00"), currency="USD")
            spec_xau = _make_spec("XAUUSDc")
            now_ms = int(datetime.now(timezone.utc).timestamp() * 1000)
            _, _, ck_key = get_current_session_checkpoint(now_ms)
            store.save_auto_state(
                PaperAutoState(
                    enabled=True,
                    setup_json=None,
                    baseline_date=ck_key,
                    baseline_equity=Decimal("100.00"),
                    bypass_daily_loss=False,
                )
            )
            q = Quote(
                symbol="XAUUSDc",
                time_msc=now_ms,
                bid=Decimal("2650.00"),
                ask=Decimal("2650.20"),
                cursor="{}",
            )
            md = SimpleNamespace(
                connected=True,
                settings=SimpleNamespace(symbol="XAUUSDc", parquet_dir=str(Path(tmp) / "ticks"), ohlcv_dir=str(Path(tmp) / "ohlcv")),
                get_symbols=lambda: [spec_xau],
                list_symbols_sync=lambda: [spec_xau],
                get_symbol_spec_sync=lambda sym: spec_xau,
                get_latest_quote=lambda sym: q,
                get_quote_age_seconds=lambda sym: 0.2,
            )
            svc = PaperTradingService(store=store, market_data=md, isolated_paper_label="X1")
            svc._specs = {"xauusdc": spec_xau}
            svc.recovery_complete = True

            p_loss = PaperPosition(
                position_id="p_dd_1",
                symbol="XAUUSDc",
                side="buy",
                volume=Decimal("0.08"),
                entry_price=Decimal("2650.00"),
                stop_loss=Decimal("2638.00"),
                take_profit=Decimal("2670.00"),
                opened_at_msc=now_ms - 5000,
                margin_used=Decimal("6.62"),
            )
            store.open_position(p_loss, cursor="{}", origin="auto_x1")
            store.close_position(
                "p_dd_1",
                PaperTrade(
                    position=p_loss,
                    exit_price=Decimal("2638.00"),
                    closed_at_msc=now_ms - 1000,
                    reason="stop_loss",
                    realized_pnl=Decimal("-9.00"),
                ),
                pnl_currency="USD",
            )
            with self.assertRaises(PaperTradingError):
                svc.open_position_with_risk(
                    symbol="XAUUSDc",
                    side="buy",
                    stop_loss=Decimal("2645.00"),
                    take_profit=Decimal("2660.00"),
                )

            db2 = Path(tmp) / "x2_paper.sqlite3"
            st2 = PaperStore(db2)
            st2.initialize(Decimal("100.00"), currency="USD")
            svc2 = PaperTradingService(store=st2, market_data=md, isolated_paper_label="X2")
            svc2._specs = {"xauusdc": spec_xau}
            svc2.recovery_complete = True
            svc2.bypass_daily_loss = True
            p_3r = PaperPosition(
                position_id="p_3r_1",
                symbol="XAUUSDc",
                side="buy",
                volume=Decimal("0.03"),
                entry_price=Decimal("2650.00"),
                stop_loss=Decimal("2640.00"),
                take_profit=Decimal("2670.00"),
                opened_at_msc=now_ms - 4000,
                margin_used=Decimal("3.97"),
            )
            st2.open_position(p_3r, cursor="{}", origin="auto_x2")
            st2.close_position(
                "p_3r_1",
                PaperTrade(
                    position=p_3r,
                    exit_price=Decimal("2630.00"),
                    closed_at_msc=now_ms - 500,
                    reason="stop_loss",
                    realized_pnl=Decimal("-16.00"),
                ),
                pnl_currency="USD",
            )
            cfg = ExperimentalFlowConfig(
                flow_id="X2",
                name="Gold Paper 3R",
                symbol="XAUUSDc",
                poi_kind="smc_poi_stack",
                trigger_tf="5min",
                setup_tf="15min",
                macro_tf="1h",
                db_path=str(db2),
                enabled=True,
                live_mode=False,
            )
            reg2 = {str(db2.resolve()): (st2, svc2)}
            runner = ExperimentalFlowRunner(
                config=cfg,
                market_data=md,
                settings=Settings(paper_db_path=str(db2)),
                journal_path=Path(tmp) / "j.jsonl",
                shared_paper_registry=reg2,
            )
            with self.assertRaises(PaperTradingError):
                runner._enforce_paper_flow_daily_stop(
                    ref_msc=now_ms,
                    quote=q,
                    origin_tag="auto_x2",
                )

    def test_major01_and_ops04_pit_legacy_ledger_and_trap_test_guard(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            ledger_p = Path(tmp) / "config_ledger.jsonl"
            t_chg = datetime(2026, 10, 15, 12, 0, 0, tzinfo=timezone.utc)
            append_config_ledger_entry(
                flow_id="X5",
                symbol="XAUUSDc",
                actor="legacy_bridge",
                old_cfg={"l2_buffer_atr_mult": 0.45, "l2_primary_rr": 1.6, "l2_min_opposing_rr": 1.1},
                new_cfg={"l2_buffer_atr_mult": 0.65, "l2_primary_rr": 2.0, "l2_min_opposing_rr": 1.3},
                ledger_path=ledger_p,
                now_utc=t_chg,
            )
            cur_x5 = {"flow_id": "X5", "buffer_atr_mult": 0.65, "primary_rr": 2.0}
            before_msc = int((t_chg - timedelta(minutes=10)).timestamp() * 1000)
            rows = read_config_ledger(ledger_p)
            pit_x5 = reconstruct_pit_config_at_msc(cur_x5, rows, before_msc, flow_id="X5")
            self.assertAlmostEqual(float(pit_x5["buffer_atr_mult"]), 0.45, places=4)
            self.assertAlmostEqual(float(pit_x5["primary_rr"]), 1.6, places=4)
            self.assertAlmostEqual(float(pit_x5["min_opposing_rr"]), 1.1, places=4)
            self.assertNotIn("l2_min_opposing_rr", pit_x5)
            self.assertNotIn("l2_buffer_atr_mult", pit_x5)

            prod_journal = Path(tmp) / "prod_decision_journal.jsonl"
            with (
                patch.object(tuning_journal, "DEFAULT_JOURNAL_PATH", prod_journal),
                patch.object(tuning_journal, "_PRODUCTION_JOURNAL_PATH", prod_journal),
            ):
                tuning_journal.append_event(
                    "blocked",
                    {
                        "symbol": "XAUUSDc",
                        "flow": "X1",
                        "mode": "paper",
                        "reason": "test",
                        "trap_code": "TRAP_TEST",
                    },
                    path=prod_journal,
                )
                self.assertFalse(prod_journal.exists())

                tuning_journal.append_event(
                    "blocked",
                    {
                        "symbol": "XAUUSDc",
                        "flow": "X1",
                        "mode": "paper",
                        "reason": "real_trap",
                        "trap_code": "FVG_INDUCEMENT",
                    },
                    path=prod_journal,
                )
                self.assertTrue(prod_journal.exists())

    def test_major02_f08_experimental_flow_sync_and_trigger_tf_momentum(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            cfg_dir = root / "configs"
            data_dir = root / "data"
            ohlcv_dir = data_dir / "ohlcv"
            cfg_dir.mkdir()
            data_dir.mkdir()
            ohlcv_dir.mkdir()
            seed_path = cfg_dir / "flows_seed.json"
            seed_path.write_text(
                json.dumps(
                    {
                        "X5": {
                            "flow_id": "X5",
                            "name": "Gold SFP",
                            "symbol": "XAUUSDc",
                            "poi_kind": "sfp_sweep",
                            "trigger_tf": "5min",
                            "setup_tf": "15min",
                            "macro_tf": "1h",
                            "db_path": str(data_dir / "x5_paper.sqlite3"),
                            "buffer_atr_mult": 0.50,
                            "primary_rr": 1.80,
                        }
                    }
                ),
                encoding="utf-8",
            )
            main_db = data_dir / "paper_trading.sqlite3"
            main_store = PaperStore(main_db)
            main_store.initialize(Decimal("40.00"))

            p_ohlcv = ParquetOHLCVStore(str(ohlcv_dir))
            now_ref_5m = pd.Timestamp.now(tz="UTC").floor("5min")
            df_5m = pd.DataFrame(
                {
                    "datetime": pd.date_range(end=now_ref_5m - pd.Timedelta(minutes=5), periods=25, freq="5min", tz="UTC"),
                    "open": np.linspace(2600.0, 2610.0, 25),
                    "high": np.linspace(2601.0, 2611.0, 25),
                    "low": np.linspace(2599.0, 2609.0, 25),
                    "close": np.linspace(2600.5, 2610.5, 25),
                }
            )
            p_ohlcv.save_frame("5min", "XAUUSDc", df_5m)
            md_stub = SimpleNamespace(
                connected=False,
                settings=SimpleNamespace(symbol="XAUUSDc", parquet_dir=str(data_dir / "ticks"), ohlcv_dir=str(ohlcv_dir)),
            )

            mgr = create_isolated_experimental_flow_manager(
                data_dir,
                ExperimentalFlowManager,
                market_data=md_stub,
                settings=Settings(paper_db_path=str(main_db), ohlcv_dir=str(ohlcv_dir)),
                config_path=seed_path,
                config_store=main_store,
                journal_path=data_dir / "j.jsonl",
            )
            mgr.update_flow_config("X5", trigger_tf="5min", buffer_atr_mult=0.62, primary_rr=2.10)
            saved_seed = json.loads(seed_path.read_text(encoding="utf-8"))
            self.assertAlmostEqual(float(saved_seed["X5"]["buffer_atr_mult"]), 0.62, places=3)
            st_row = main_store.get_auto_state("XAUUSDc")
            self.assertAlmostEqual(float(st_row.l2_buffer_atr_mult), 0.62, places=3)

            runner = mgr.runners["X5"]
            mom_df = runner.service._get_paper_momentum_frame("XAUUSDc")
            self.assertIsNotNone(mom_df)
            assert mom_df is not None
            self.assertFalse(mom_df.empty)

    def test_major03_and_major04_mmap_lock_and_slice_after_gap_merge_1to1(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            base = Path(tmp)
            env_dir = base / "radar_vector_mmap_env"
            locked_dir = base / "radar_vector_mmap_locked"
            stale_dir = base / "radar_vector_mmap_stale"
            for d in (env_dir, stale_dir):
                d.mkdir()
                (d / "manifest.json").write_text("{}", encoding="utf-8")
            MmapBundle.export(locked_dir, {}, {})
            attached = MmapBundle.attach(locked_dir)
            old_ts = time.time() - 99999
            for d in (env_dir, locked_dir, stale_dir):
                os.utime(d, (old_ts, old_ts))
            try:
                with patch.dict(os.environ, {VECTOR_MMAP_ENV_VAR: str(env_dir)}):
                    removed = cleanup_stale_mmap_dirs([base], max_age_hours=0.01)
                self.assertEqual(len(removed), 1)
                self.assertTrue(env_dir.exists())
                self.assertTrue(locked_dir.exists())
                self.assertFalse(stale_dir.exists())
            finally:
                attached.close()

        tick_msc = np.array([100_000, 110_000, 500_000, 510_000], dtype=np.int64)
        tick_bid = np.array([2650.0, 2650.5, 2651.0, 2651.2], dtype=np.float64)
        tick_ask = np.array([2650.2, 2650.7, 2651.2, 2651.4], dtype=np.float64)
        sub_msc = np.array([180_000, 240_000, 300_000], dtype=np.int64)
        sub_bid = np.array([2640.0, 2635.0, 2648.0], dtype=np.float64)
        sub_ask = np.array([2640.2, 2635.2, 2648.2], dtype=np.float64)

        tensor = PriceStreamTensor(
            symbol="XAUUSDc",
            spread_cost=0.2,
            slippage_cost=0.0,
            tick_msc=tick_msc,
            tick_bid=tick_bid,
            tick_ask=tick_ask,
            sub_msc=sub_msc,
            sub_bid=sub_bid,
            sub_ask=sub_ask,
        )
        bt_stream = SymbolPriceStream.from_tensor(tensor)

        t1, bid1, ask1, ex1 = tensor.slice_after(90_000, max_days=1)
        t2, bid2, ask2, ex2 = bt_stream.slice_after(90_000, max_days=1)
        np.testing.assert_array_equal(t1, t2)
        np.testing.assert_array_almost_equal(bid1, bid2)
        np.testing.assert_array_almost_equal(ask1, ask2)
        self.assertFalse(ex1)
        self.assertEqual(ex1, ex2)
        self.assertIn(240_000, t1.tolist())
        self.assertLessEqual(float(np.min(bid1)), 2635.0)

    def test_major05_and_major06_manual_sl_tp_origin_and_boss_be(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            store = PaperStore(Path(tmp) / "live.sqlite3")
            store.initialize(Decimal("40.00"))
            settings = Settings(paper_db_path=str(Path(tmp) / "live.sqlite3"))
            live_svc = LiveMT5TradingService(market_data=MagicMock(), settings=settings, store=store)

            spec_fx = _make_spec("EURUSDc")
            sl_fx, tp_fx = _default_manual_sl_tp("buy", Decimal("1.08500"), spec_fx)
            self.assertGreater(sl_fx, Decimal("1.00000"))
            self.assertLess(sl_fx, Decimal("1.08500"))
            self.assertGreater(tp_fx, Decimal("1.08500"))

            spec_btc = _make_spec("BTCUSDc")
            sl_btc, tp_btc = _default_manual_sl_tp("sell", Decimal("90000.00"), spec_btc)
            self.assertGreater(sl_btc, Decimal("90000.00"))
            self.assertLess(tp_btc, Decimal("90000.00"))

            manual_pos_none_magic = SimpleNamespace(ticket=987654, symbol="XAUUSDc", magic=None)
            manual_pos_wrong_magic = SimpleNamespace(ticket=987655, symbol="XAUUSDc", magic=0)
            auto_pos_right_magic = SimpleNamespace(ticket=987656, symbol="XAUUSDc", magic=live_svc.magic)
            self.assertEqual(live_svc._position_origin(manual_pos_none_magic), "manual")
            self.assertEqual(live_svc._position_origin(manual_pos_wrong_magic), "manual")
            self.assertNotEqual(live_svc._position_origin(auto_pos_right_magic), "manual")

            spec_xau = _make_spec("XAUUSDc")
            q0 = Quote(symbol="XAUUSDc", time_msc=1700000000000, bid=Decimal("2650.00"), ask=Decimal("2650.20"), cursor="{}")
            md = SimpleNamespace(
                connected=True,
                settings=SimpleNamespace(symbol="XAUUSDc", parquet_dir=str(Path(tmp) / "ticks"), ohlcv_dir=str(Path(tmp) / "ohlcv")),
                get_symbols=lambda: [spec_xau],
                list_symbols_sync=lambda: [spec_xau],
                get_symbol_spec_sync=lambda sym: spec_xau,
                get_latest_quote=lambda sym: q0,
                get_quote_age_seconds=lambda sym: 0.2,
            )
            boss = BossFlowManager(
                settings=settings,
                market_data=md,
                data_dir=Path(tmp) / "boss_be_data",
            )
            boss.service._specs = {"xauusdc": spec_xau}
            boss.service.recovery_complete = True
            boss.service.bypass_daily_loss = True
            opened = boss.service.open_position_with_risk(
                symbol="XAUUSDc",
                side="buy",
                stop_loss=Decimal("2640.20"),
                take_profit=Decimal("2680.20"),
                origin="flow_BOSS",
            )
            q_105r = Quote(symbol="XAUUSDc", time_msc=1700000050000, bid=Decimal("2660.70"), ask=Decimal("2660.90"), cursor="{}")
            boss.process_tick(q_105r)
            open_list = boss.store.get_open_positions()
            self.assertEqual(len(open_list), 1)
            self.assertEqual(open_list[0].position_id, opened.position_id)
            self.assertEqual(open_list[0].stop_loss, Decimal("2640.20"))

    def test_major07_unified_cooldown_and_silver_bullet_hydration(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            iso_db = Path(tmp) / "x5_paper.sqlite3"
            live_db = Path(tmp) / "paper_trading.sqlite3"
            iso_store = PaperStore(iso_db)
            iso_store.initialize(Decimal("40.00"))
            live_store = PaperStore(live_db)
            live_store.initialize(Decimal("40.00"))

            ref_utc = pd.Timestamp("2026-10-15 15:00:00+00:00")
            sl_ms = int((ref_utc - pd.Timedelta(hours=1)).timestamp() * 1000)
            p_sl = PaperPosition(
                position_id="p_sl_iso",
                symbol="XAUUSDc",
                side="buy",
                volume=Decimal("0.01"),
                entry_price=Decimal("2650.00"),
                stop_loss=Decimal("2640.00"),
                take_profit=Decimal("2670.00"),
                opened_at_msc=sl_ms - 60000,
                margin_used=Decimal("1.32"),
            )
            iso_store.open_position(p_sl, cursor="{}", origin="auto_x5")
            iso_store.close_position(
                "p_sl_iso",
                PaperTrade(
                    position=p_sl,
                    exit_price=Decimal("2639.90"),
                    closed_at_msc=sl_ms,
                    reason="stop_loss",
                    realized_pnl=Decimal("-10.10"),
                ),
                pnl_currency="USD",
            )
            p_be_slip = PaperPosition(
                position_id="p_be_slip",
                symbol="XAUUSDc",
                side="sell",
                volume=Decimal("0.01"),
                entry_price=Decimal("2650.00"),
                stop_loss=Decimal("2649.80"),
                take_profit=Decimal("2630.00"),
                opened_at_msc=sl_ms - 60000,
                margin_used=Decimal("1.32"),
            )
            iso_store.open_position(p_be_slip, cursor="{}", origin="auto_x5")
            iso_store.close_position(
                "p_be_slip",
                PaperTrade(
                    position=p_be_slip,
                    exit_price=Decimal("2650.30"),
                    closed_at_msc=sl_ms,
                    reason="stop_loss",
                    realized_pnl=Decimal("-0.30"),
                ),
                pnl_currency="USD",
            )

            md_stub = SimpleNamespace(
                connected=False,
                settings=SimpleNamespace(symbol="XAUUSDc", parquet_dir=str(Path(tmp) / "ticks"), ohlcv_dir=str(Path(tmp) / "ohlcv")),
            )
            live_svc = SimpleNamespace(store=live_store)
            paper_svc = PaperTradingService(store=iso_store, market_data=md_stub, isolated_paper_label="X5")
            cfg = ExperimentalFlowConfig(
                flow_id="X5",
                name="Gold SFP",
                symbol="XAUUSDc",
                poi_kind="sfp_sweep",
                trigger_tf="5min",
                setup_tf="15min",
                macro_tf="1h",
                db_path=str(iso_db),
                same_side_sl_cooldown_hours=4.0,
                live_mode=True,
            )
            reg_x5 = {str(iso_db.resolve()): (iso_store, paper_svc)}
            runner = ExperimentalFlowRunner(
                config=cfg,
                market_data=md_stub,
                settings=Settings(paper_db_path=str(live_db)),
                live_executor=live_svc,
                journal_path=Path(tmp) / "j.jsonl",
                shared_paper_registry=reg_x5,
            )
            self.assertTrue(runner._is_in_same_side_sl_cooldown("buy", ref_utc, use_live=True, origin_tag="auto_x5"))
            self.assertFalse(runner._is_in_same_side_sl_cooldown("sell", ref_utc, use_live=True, origin_tag="auto_x5"))

            sb_db = Path(tmp) / "sb_paper.sqlite3"
            sb_store = PaperStore(sb_db)
            sb_store.initialize(Decimal("40.00"))
            now_utc = datetime.now(timezone.utc)
            ny_am_dt = now_utc.replace(hour=15, minute=20, second=0, microsecond=0)
            if ny_am_dt > now_utc:
                ny_am_dt -= timedelta(days=1)
            ny_ms = int(ny_am_dt.timestamp() * 1000)
            p_sb = PaperPosition(
                position_id="p_sb_1",
                symbol="XAUUSDc",
                side="buy",
                volume=Decimal("0.01"),
                entry_price=Decimal("2650.00"),
                stop_loss=Decimal("2645.00"),
                take_profit=Decimal("2660.00"),
                opened_at_msc=ny_ms,
                margin_used=Decimal("1.32"),
            )
            sb_store.open_position(p_sb, cursor="{}", origin="auto_x8")
            sb_cfg = ExperimentalFlowConfig(
                flow_id="X8",
                name="SB Flow",
                symbol="XAUUSDc",
                poi_kind="silver_bullet",
                trigger_tf="5min",
                setup_tf="15min",
                macro_tf="1h",
                db_path=str(sb_db),
                live_mode=False,
            )
            sb_svc = PaperTradingService(store=sb_store, market_data=md_stub, isolated_paper_label="X8")
            reg_sb = {str(sb_db.resolve()): (sb_store, sb_svc)}
            sb_runner = ExperimentalFlowRunner(
                config=sb_cfg,
                market_data=md_stub,
                settings=Settings(paper_db_path=str(sb_db)),
                journal_path=Path(tmp) / "j2.jsonl",
                shared_paper_registry=reg_sb,
            )
            exp_kz, expected_day_id = check_silver_bullet_killzone(pd.Timestamp(ny_ms, unit="ms", tz="UTC"))
            self.assertIsNotNone(exp_kz)
            assert exp_kz is not None
            self.assertIn((expected_day_id, exp_kz), sb_runner._silver_bullet_used_windows)

            _ = SMCZone(lower=2648.0, upper=2650.0, side="buy", kind="order_block", formed_at=pd.Timestamp.now(tz="UTC"))

    def test_major08_09_10_htf_clock_boss_discovery_j1_notifier_and_trampoline(self) -> None:
        t0 = datetime(2026, 10, 15, 1, 59, 58, tzinfo=timezone.utc)
        t1 = datetime(2026, 10, 15, 2, 0, 3, tzinfo=timezone.utc)
        rebuilt: list[datetime] = []
        df_dummy = pd.DataFrame({"datetime": [t0], "open": [1.0], "high": [1.0], "low": [1.0], "close": [1.0]})
        store_mock = MagicMock()
        store_mock.latest_datetime.return_value = None
        prof_mock = SimpleNamespace(required_tf_counts=lambda: {"1h": 10})
        _run_htf_ohlcv_sync_cycle(
            now_dt=t0,
            syms_to_sync=("XAUUSDc",),
            tf_secs={"1h": 3600},
            ohlcv_store=store_mock,
            fetch_fn=lambda sym, tf, count: df_dummy,
            market_data=None,
            is_live_mt5=True,
            is_prod_map_target=True,
            last_rebuilt_hour_epoch=(int(t0.timestamp()) // 3600),
            last_heartbeat_hour_epoch=None,
            get_plan_profile_fn=lambda sym: prof_mock,
            rebuild_plan_fn=lambda md, **kw: (rebuilt.append(kw["as_of_utc"]) or {"updated_at": "2026-10-15T02:00:03Z"}),
            clock_fn=lambda: t1,
        )
        self.assertEqual(len(rebuilt), 1)
        self.assertEqual(rebuilt[0], t1)

        boss_stub = SimpleNamespace(enabled=True, live_mode=False)
        modes = collect_runtime_flow_modes(None, None, boss_flow=boss_stub)
        self.assertIn("BOSS", modes)
        self.assertEqual(modes["BOSS"], "PAPER")

        with tempfile.TemporaryDirectory() as tmp:
            data_d = Path(tmp) / "data"
            cfg_d = Path(tmp) / "configs"
            data_d.mkdir()
            cfg_d.mkdir()
            (cfg_d / "flows_seed.json").write_text(json.dumps({}), encoding="utf-8")
            (data_d / "boss_settings.json").write_text(
                json.dumps({"enabled": True, "live_mode": False}),
                encoding="utf-8",
            )
            peers_no_boss = discover_peer_flows_readonly(root_dir=Path(tmp))
            self.assertNotIn("BOSS", [p["flow_id"] for p in peers_no_boss])
            peers = discover_peer_flows_readonly(root_dir=Path(tmp), include_boss=True)
            peer_ids = [p["flow_id"] for p in peers]
            self.assertIn("BOSS", peer_ids)

        notifier.reset_smc_plan_alert_cache()
        pos_j1 = SimpleNamespace(
            position_id="pj1",
            symbol="USDJPYc",
            side="sell",
            volume=Decimal("0.01"),
            entry_price=Decimal("150.000"),
            stop_loss=Decimal("150.300"),
            take_profit=Decimal("149.400"),
            opened_at_msc=1000,
        )
        msg_j1 = notifier.format_position_opened_message(pos_j1, origin="auto_j1")
        self.assertIn("Range Mean-Reversion", msg_j1)
        sent_texts: list[str] = []
        settings_cb = Settings(telegram_bot_token="tok", telegram_chat_id="123")
        with patch.object(notifier, "dispatch_telegram_notify", side_effect=lambda *a, **kw: sent_texts.append(str(a[1]))):
            notifier.notify_circuit_breaker_blocked(
                settings_cb,
                symbol="XAUUSDc",
                side="buy",
                entry_price=2650.0,
                stop_loss=2645.0,
                take_profit=2660.0,
                reason="Daily stop",
                flow="X1",
                bar_time="2026-10-15T12:00:00+00:00",
            )
            notifier.notify_circuit_breaker_blocked(
                settings_cb,
                symbol="XAUUSDc",
                side="buy",
                entry_price=2650.0,
                stop_loss=2645.0,
                take_profit=2660.0,
                reason="Daily stop",
                flow="X5",
                bar_time="2026-10-15T12:00:00+00:00",
            )
        self.assertEqual(len(sent_texts), 2)

        with (
            patch("subprocess.Popen") as popen_mock,
            patch("app.main.os.kill") as kill_mock,
            patch("time.sleep"),
        ):
            _restart_uvicorn_process()
            self.assertTrue(popen_mock.called)
            cmd_args = popen_mock.call_args[0][0]
            self.assertEqual(cmd_args[1], "-c")
            self.assertIn("os.kill(ppid, 0)", cmd_args[2])
            self.assertIn("s.bind((host, port))", cmd_args[2])
            self.assertTrue(kill_mock.called)

    def test_major11_f04_f06_f07_f10_and_minors(self) -> None:
        out_partial = classify_close_outcome(
            "stop_loss",
            Decimal("0.45"),
            side="buy",
            entry_price=Decimal("2650.00"),
            stop_loss=Decimal("2650.20"),
            symbol="XAUUSDc",
            partial_tp_done=True,
        )
        self.assertEqual(out_partial, "trailing_profit")

        out_be_slip = classify_close_outcome(
            "stop_loss",
            Decimal("-0.12"),
            side="buy",
            entry_price=Decimal("2650.00"),
            stop_loss=Decimal("2650.15"),
            symbol="XAUUSDc",
            exit_price=Decimal("2649.88"),
        )
        self.assertEqual(out_be_slip, "break_even")

        out_real_sl = classify_close_outcome(
            "stop_loss",
            Decimal("-0.40"),
            side="buy",
            entry_price=Decimal("2650.00"),
            stop_loss=Decimal("2645.00"),
            symbol="XAUUSDc",
            exit_price=Decimal("2644.95"),
        )
        self.assertEqual(out_real_sl, "stop_loss")

        snapped_xau = _snap_dec("XAUUSDc", Decimal("2650.1234567"))
        self.assertEqual(snapped_xau, Decimal("2650.12"))
        snapped_eur = _snap_dec("EURUSDc", Decimal("1.0851234"))
        self.assertEqual(snapped_eur, Decimal("1.08512"))

        bounds_no_reg = resolve_dynamic_sl_tp_bounds(
            "XAUUSDc",
            current_price=10000.00,
            regime_atr_15m=None,
        )
        self.assertAlmostEqual(bounds_no_reg["min_dist"], 9.00, places=3)

        with tempfile.TemporaryDirectory() as tmp:
            data_dir = Path(tmp)
            x5_db = data_dir / "xau_x5_paper_trading.sqlite3"
            st = PaperStore(x5_db)
            st.initialize(Decimal("40.00"))
            start_utc = pd.Timestamp("2026-10-15 12:00:00+00:00")
            t_sl_ms = int((start_utc - pd.Timedelta(hours=1)).timestamp() * 1000)

            p1 = PaperPosition(
                position_id="c_sl",
                symbol="XAUUSDc",
                side="buy",
                volume=Decimal("0.01"),
                entry_price=Decimal("2650.00"),
                stop_loss=Decimal("2644.00"),
                take_profit=Decimal("2662.00"),
                opened_at_msc=t_sl_ms - 60000,
                margin_used=Decimal("1.32"),
            )
            st.open_position(p1, cursor="{}", origin="auto_x5")
            st.close_position(
                "c_sl",
                PaperTrade(
                    position=p1,
                    exit_price=Decimal("2643.90"),
                    closed_at_msc=t_sl_ms,
                    reason="stop_loss",
                    realized_pnl=Decimal("-6.10"),
                ),
                pnl_currency="USD",
            )
            p2 = PaperPosition(
                position_id="c_be_slip",
                symbol="XAUUSDc",
                side="sell",
                volume=Decimal("0.01"),
                entry_price=Decimal("2650.00"),
                stop_loss=Decimal("2649.85"),
                take_profit=Decimal("2638.00"),
                opened_at_msc=t_sl_ms - 60000,
                margin_used=Decimal("1.32"),
            )
            st.open_position(p2, cursor="{}", origin="auto_x5")
            st.close_position(
                "c_be_slip",
                PaperTrade(
                    position=p2,
                    exit_price=Decimal("2650.20"),
                    closed_at_msc=t_sl_ms,
                    reason="stop_loss",
                    realized_pnl=Decimal("-0.20"),
                ),
                pnl_currency="USD",
            )
            sl_map, _ = _resolve_db_carry_sl_cooldowns("XAUUSDc", "X5", start_utc, data_dir=data_dir)
            self.assertIn("buy", sl_map)
            self.assertNotIn("sell", sl_map)

            tick_store = ParquetTickStore(str(data_dir / "ticks"))
            sym_dir = data_dir / "ticks" / "XAUUSDC"
            sym_dir.mkdir(parents=True)
            old_day = (datetime.now(timezone.utc) - timedelta(days=40)).strftime("%Y%m%d")
            pq_f = sym_dir / f"{old_day}.parquet"
            lk_f = sym_dir / f"{old_day}.parquet.lock"
            pq_f.write_bytes(b"test")
            lk_f.write_bytes(b"")
            deleted = tick_store.purge_older_than(days=10)
            self.assertEqual(deleted, 1)
            self.assertFalse(pq_f.exists())
            self.assertFalse(lk_f.exists())

        arr_inf = np.array([100.0, np.inf, 101.0, 102.0, 103.0, 104.0, 105.0, 106.0, 107.0, 108.0] * 4, dtype=np.float64)
        s_inf = pd.Series(arr_inf)
        self.assertTrue(np.isfinite(float(ema(s_inf, 5).iloc[-1])))
        self.assertTrue(np.isfinite(float(rsi(s_inf, 5).iloc[-1])))
        self.assertTrue(np.isfinite(float(wilder_rsi(s_inf, 5).iloc[-1])))
        self.assertTrue(np.isfinite(float(vector_ema(arr_inf, 5)[-1])))
        self.assertTrue(np.isfinite(float(vector_wilder_rsi(arr_inf, 5)[-1])))

        df_inf = pd.DataFrame(
            {
                "open": arr_inf,
                "high": arr_inf + 1.0,
                "low": arr_inf - 1.0,
                "close": arr_inf,
            }
        )
        self.assertTrue(np.isfinite(float(atr(df_inf, 5).iloc[-1])))
        self.assertTrue(np.isfinite(float(adx(df_inf, 5).iloc[-1])))
        self.assertTrue(np.isfinite(float(vector_atr(df_inf["high"].to_numpy(), df_inf["low"].to_numpy(), df_inf["close"].to_numpy(), 5)[-1])))
        self.assertTrue(np.isfinite(float(vector_adx(df_inf["high"].to_numpy(), df_inf["low"].to_numpy(), df_inf["close"].to_numpy(), 5)[-1])))


if __name__ == "__main__":
    unittest.main()

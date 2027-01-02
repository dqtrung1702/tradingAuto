from __future__ import annotations

import ast
from datetime import datetime, timedelta, timezone
from decimal import Decimal
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import MagicMock, patch

from app import paper_trading, plan_api, trading_report
from app.boss_flow import BossFlowManager
from app.config import Settings
from app.effective_config import EffectiveConfigSnapshot
from app.experimental_flows import ExperimentalFlowManager, FlowConfig
from app.live_trading import LiveMT5TradingService
from app.paper_store import PaperStore
from app.paper_trading import Quote, SymbolSpec
from app.smc_auto import SMCAutoManager
from tools import agent_bus


class TestCoordinationAndBugFixes(unittest.TestCase):
    def test_validate_open_order_respects_custom_leverage(self) -> None:
        spec = SymbolSpec(
            symbol="XAUUSDc",
            digits=2,
            tick_size=Decimal("0.01"),
            volume_min=Decimal("0.01"),
            volume_max=Decimal("100"),
            volume_step=Decimal("0.01"),
            contract_size=Decimal("1"),
            currency_base="XAU",
            currency_profit="USD",
            currency_margin="USD",
            trade_calc_mode=paper_trading.TRADE_CALC_MODE_CFDLEVERAGE,
        )
        quote = Quote(
            symbol="XAUUSDc",
            bid=Decimal("2500.00"),
            ask=Decimal("2500.50"),
            time_msc=1_700_000_000_000,
            cursor="1700000000000:0",
        )
        margin_avail = Decimal("7.00")
        with self.assertRaises(paper_trading.PaperTradingError):
            paper_trading.validate_open_order(
                "buy",
                Decimal("1.00"),
                Decimal("2490.00"),
                Decimal("2520.00"),
                quote,
                spec,
                margin_avail,
                Decimal("1"),
            )
        paper_trading.validate_open_order(
            "buy",
            Decimal("1.00"),
            Decimal("2490.00"),
            Decimal("2520.00"),
            quote,
            spec,
            margin_avail,
            Decimal("1"),
            leverage=Decimal("500"),
        )

    def test_boss_enqueue_entry_no_zombie_pending_job_when_worker_pops_immediately(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            mgr = BossFlowManager(data_dir=Path(td))
            mgr._config["enabled"] = True
            mgr._config["cooldown_seconds"] = 0
            ev = {
                "signal_id": "X1:100",
                "flow_id": "X1",
                "origin_flow_id": "X1",
                "symbol": "XAUUSDc",
                "trigger_source": "auto",
                "payload": {"symbol": "XAUUSDc", "mode": "paper", "timeframes": {}},
            }

            with patch.object(mgr, "start") as mock_start:
                ok = mgr.enqueue_entry(ev)
                self.assertTrue(ok)
                mock_start.assert_called_once()
                self.assertEqual(len(mgr._pending_jobs), 1)
                dup = mgr.enqueue_entry(ev)
                self.assertFalse(dup)
                queued_item = mgr._queue.get_nowait()
                jid = queued_item["job_id"]
                with mgr._lock:
                    popped = mgr._pending_jobs.pop(jid, None)
                self.assertIsNotNone(popped)
                self.assertEqual(len(mgr._pending_jobs), 0)

    def test_experimental_flow_sync_from_disk_short_circuits_on_missing_files_tuple(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            cfg_path = Path(td) / "missing.json"
            mgr = ExperimentalFlowManager.__new__(ExperimentalFlowManager)
            mgr._use_db_config = False
            mgr._last_config_mtime = (1.0, 2.0, 3.0)
            mgr.config_path = cfg_path
            mgr._single_custom_config = True
            mgr._load_overrides_strict = MagicMock(side_effect=AssertionError("should not be called"))
            self.assertFalse(mgr.sync_from_disk_if_changed())
            mgr._load_overrides_strict.assert_not_called()

    def test_smc_auto_manager_set_bypass_daily_loss_respects_symbol(self) -> None:
        mgr = SMCAutoManager.__new__(SMCAutoManager)
        eng_xau = MagicMock()
        eng_btc = MagicMock()
        mgr.engines = {"XAUUSDc": eng_xau, "BTCUSDc": eng_btc}
        mgr.get_engine = lambda s: mgr.engines.get(s)
        mgr.set_bypass_daily_loss(True, reset_capital=False, symbol="XAUUSDc")
        eng_xau.set_bypass_daily_loss.assert_called_once_with(True, reset_capital=False)
        eng_btc.set_bypass_daily_loss.assert_not_called()

        mgr.set_bypass_daily_loss(False, reset_capital=True)
        eng_xau.set_bypass_daily_loss.assert_called_with(False, reset_capital=True)
        eng_btc.set_bypass_daily_loss.assert_called_once_with(False, reset_capital=True)

    def test_rebuild_all_symbols_plan_sync_fails_closed_on_map_load_error(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            settings = Settings(
                _env_file=None,
                paper_db_path=str(Path(tmp) / "paper.sqlite3"),
                ohlcv_dir=str(Path(tmp) / "ohlcv"),
            )
            with patch.object(plan_api, "get_settings", return_value=settings):
                with patch.object(plan_api.liquidity_context, "load_map_or_raise", side_effect=OSError("disk locked")):
                    with patch.object(plan_api, "_atomic_save_map") as mock_save:
                        with patch("app.econ_calendar.fetch_and_update_events", return_value={}):
                            with patch("scripts.build_daily_liquidity_map.extract_symbol_map", return_value={}):
                                with self.assertRaises(OSError):
                                    plan_api.rebuild_all_symbols_plan_sync()
                                mock_save.assert_not_called()

    def test_live_ensure_ready_refreshes_degraded_snapshot_and_process_tick_skips_redundant_ipc(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            store = PaperStore(Path(td) / "paper.sqlite3")
            store.initialize()
            degraded_snap = EffectiveConfigSnapshot(
                flows=(),
                config_hash="abc",
                degraded_reasons=("transient_lock",),
            )
            healthy_snap = EffectiveConfigSnapshot(
                flows=(),
                config_hash="def",
                degraded_reasons=(),
            )
            svc = LiveMT5TradingService(
                settings=Settings(),
                store=store,
                market_data=MagicMock(),
                effective_config_snapshot=degraded_snap,
            )
            svc._initialized = True
            with patch("app.live_trading.resolve_effective_config_snapshot", return_value=healthy_snap):
                with patch.object(svc, "live_account_snapshot", return_value={"ok": True, "error": None}):
                    ok, reason = svc.ensure_ready()
            self.assertTrue(ok)
            self.assertIsNone(reason)
            self.assertFalse(svc.effective_config_snapshot.degraded)

            svc._last_live_equity_sample = {
                "time_msc": 1_700_000_000_500,
                "login": 1,
                "currency": "USD",
                "balance": Decimal("1000"),
                "equity": Decimal("1000"),
            }
            svc._last_live_tick_msc = 1_700_000_000_600
            with patch("app.live_trading.mt5") as mock_mt5:
                mock_mt5.positions_get.return_value = ()
                with patch.object(svc, "_authoritative_mt5_account") as mock_auth:
                    q_older = Quote(symbol="EURUSDc", bid=Decimal("1.1"), ask=Decimal("1.1001"), time_msc=1_700_000_000_400, cursor="1700000000400:0")
                    svc.process_tick(q_older)
                    self.assertEqual(svc._last_live_tick_msc, 1_700_000_000_600)
                    q_within_1s = Quote(symbol="XAUUSDc", bid=Decimal("2500"), ask=Decimal("2500.5"), time_msc=1_700_000_000_900, cursor="1700000000900:0")
                    svc.process_tick(q_within_1s)
                    self.assertEqual(svc._last_live_tick_msc, 1_700_000_000_900)
                    mock_auth.assert_not_called()

    def test_trading_report_does_not_resurrect_disabled_core_flow(self) -> None:
        disabled_x1 = FlowConfig(
            flow_id="X1",
            name="X1",
            symbol="XAUUSDc",
            enabled=False,
            live_mode=False,
            poi_kind="ob_only",
            trigger_tf="15min",
            setup_tf="1h",
            macro_tf="4h",
        )
        with tempfile.TemporaryDirectory() as td:
            with patch.object(trading_report, "resolve_effective_flow_configs", return_value=[disabled_x1]):
                roster = trading_report._build_symbol_flow_roster("XAUUSDc", Path(td))
        fids = {item["flow_id"].upper() for item in roster}
        self.assertNotIn("X1", fids)

    def test_agent_bus_update_locks_does_not_recreate_released_run_id(self) -> None:
        now = datetime(2026, 12, 25, 12, 0, tzinfo=timezone.utc)
        parity = {
            "run_id": "run_alert_1",
            "generated_at_utc": (now - timedelta(minutes=30)).isoformat(),
            "per_flow": {"X5": {"symbol": "XAUUSDc", "LOGIC_PARITY_ALERT": 1}},
        }
        entries = [
            {
                "id": "RJ-1",
                "kind": "parity_investigation",
                "verdict": "ADOPTED",
                "flows": ["X5"],
                "logged_at_utc": (now - timedelta(minutes=10)).isoformat(),
            }
        ]
        roster = {"X5": {"symbol": "XAUUSDc"}}
        p1, created1, released1 = agent_bus.update_locks({"locks": [], "released": []}, parity, entries, roster, now)
        self.assertEqual(len(created1), 1)
        self.assertEqual(len(released1), 1)
        self.assertEqual(p1["locks"], [])

        p2, created2, released2 = agent_bus.update_locks(p1, parity, entries, roster, now + timedelta(minutes=5))
        self.assertEqual(created2, [])
        self.assertEqual(released2, [])
        self.assertEqual(p2["locks"], [])

    def test_update_smc_params_has_no_utf8_bom(self) -> None:
        p = Path(__file__).resolve().parent.parent / "scripts" / "update_smc_params.py"
        raw = p.read_bytes()
        self.assertFalse(raw.startswith(b"\xef\xbb\xbf"))
        ast.parse(p.read_text(encoding="utf-8"))

    def test_monthly_strategy_audit_custom_root_uses_current_tuning_paths(self) -> None:
        src = (Path(__file__).resolve().parent.parent / "scripts" / "monthly_strategy_audit.py").read_text(encoding="utf-8")
        self.assertNotIn("ohlcv_14d", src)
        self.assertNotIn("_candidates.parquet", src)
        self.assertIn("_signals.parquet", src)

    def test_mcp_run_backtest_default_does_not_match_full_manifest(self) -> None:
        from tools import radartrading_mcp as mcp_mod

        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            runs_dir = root / "data" / "backtest_runs"
            runs_dir.mkdir(parents=True, exist_ok=True)
            manifest = {
                "run_id": "full_run_1",
                "generated_at_utc": datetime.now(timezone.utc).isoformat(),
                "start_utc": "2025-12-01T00:00:00+00:00",
                "cli_args": "python scripts/backtest_live_parity.py --flows X5 --full",
                "config_sha256": "abc123",
                "effective_config": {"config_hash": "abc123"},
                "trades": [],
            }
            (runs_dir / "run_20261225T000000Z_full1.json").write_text(json.dumps(manifest), encoding="utf-8")
            with patch.object(mcp_mod, "get_flows_roster_ssot", return_value={"effective_config": {"config_hash": "abc123"}, "flows": {"X5": {}}}):
                with self.assertRaises(FileNotFoundError):
                    mcp_mod.execute_mcp_tool(
                        "radartrading_run_backtest",
                        {"flows": "X5", "reuse_cached_manifest": True},
                        root_dir=root,
                    )

    def test_mt5_feed_and_live_service_share_ipc_lock(self) -> None:
        from app.ingestion import MT5_IPC_LOCK, MT5Feed

        feed = MT5Feed(Settings())
        with tempfile.TemporaryDirectory() as td:
            store = PaperStore(Path(td) / "paper.sqlite3")
            store.initialize()
            svc = LiveMT5TradingService(settings=Settings(), store=store, market_data=MagicMock())
            self.assertIs(feed._mt5_lock, MT5_IPC_LOCK)
            self.assertIs(svc._lock, MT5_IPC_LOCK)

    def test_paper_process_tick_skips_cursor_write_when_no_open_positions(self) -> None:
        from app.paper_api import PaperTradingService

        with tempfile.TemporaryDirectory() as td:
            store = PaperStore(Path(td) / "paper.sqlite3")
            store.initialize()
            svc = PaperTradingService(store=store, market_data=MagicMock())
            q = Quote(
                symbol="XAUUSDc",
                bid=Decimal("2500.00"),
                ask=Decimal("2500.50"),
                time_msc=1_700_000_000_000,
                cursor="1700000000000:1",
            )
            with patch.object(store, "set_tick_cursor", wraps=store.set_tick_cursor) as mock_cur:
                svc.process_tick(q, persist_cursor=True, update_watchlist=False)
                mock_cur.assert_not_called()

    def test_bridge_update_smc_params_syncs_experimental_flow_configs(self) -> None:
        from types import SimpleNamespace
        from app.bridge_api import BridgeParamUpdateRequest, bridge_update_smc_params

        with tempfile.TemporaryDirectory() as td:
            store = PaperStore(Path(td) / "paper.sqlite3")
            store.initialize()
            exp_mgr = MagicMock()
            exp_mgr.runners = {"X1": MagicMock(), "X5": MagicMock()}
            req_obj = SimpleNamespace(
                app=SimpleNamespace(
                    state=SimpleNamespace(
                        paper_store=store,
                        smc_auto_engine=None,
                        experimental_flows=exp_mgr,
                        root_dir=Path(td),
                    )
                )
            )
            body = BridgeParamUpdateRequest(
                symbol="XAUUSDc",
                displacement_mult=1.55,
                l2_primary_rr=1.85,
                log_cooldown=False,
            )
            with (
                patch("app.bridge_api.verify_bridge_access"),
                patch("tools.agent_bus.find_blocking_locks", return_value=[]),
            ):
                res = bridge_update_smc_params(body, req_obj)
            self.assertTrue(res["ok"])
            calls = {c.args[0]: c.kwargs for c in exp_mgr.update_flow_config.call_args_list}
            self.assertEqual(calls["X1"]["displacement_mult"], 1.55)
            self.assertEqual(calls["X5"]["primary_rr"], 1.85)

    def test_tuning_atomic_writers_leave_no_tmp_files(self) -> None:
        import pandas as pd
        from scripts.tuning_common import atomic_write_parquet, atomic_write_text

        with tempfile.TemporaryDirectory() as td:
            base = Path(td)
            txt_p = base / "report.md"
            atomic_write_text(txt_p, "hello atomic")
            self.assertEqual(txt_p.read_text(encoding="utf-8"), "hello atomic")

            pq_p = base / "signals.parquet"
            df = pd.DataFrame({"a": [1, 2], "b": ["x", "y"]})
            atomic_write_parquet(df, pq_p)
            loaded = pd.read_parquet(pq_p)
            self.assertEqual(len(loaded), 2)
            self.assertEqual(list(base.glob("*.tmp")), [])

    def test_backtest_sfp_flow_uses_300_bar_window_matching_runtime(self) -> None:
        src = (Path(__file__).resolve().parent.parent / "scripts" / "backtest_live_parity.py").read_text(encoding="utf-8")
        self.assertIn("t_sub = t_df.iloc[max(0, i - 299) : i + 1].reset_index(drop=True)", src)
        self.assertNotIn("t_sub = t_df.iloc[max(0, i - 119) : i + 1].reset_index(drop=True)", src)


if __name__ == "__main__":
    unittest.main()

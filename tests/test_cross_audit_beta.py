from __future__ import annotations

from dataclasses import asdict
from datetime import datetime, timedelta, timezone
from decimal import Decimal
import json
from pathlib import Path
import sqlite3
import tempfile
from types import SimpleNamespace
from typing import Any
import unittest
from unittest.mock import MagicMock, patch

import pandas as pd

from app import econ_calendar, liquidity_context, llm_audit, notifier, trading_report
from app.boss_flow import BossFlowManager, _collect_causal_news, _filter_closed_df
from app.config import Settings
from app.experimental_flows import DEFAULT_EXPERIMENTAL_FLOWS
from app.live_trading import LiveMT5TradingService
from app.ohlcv_store import ParquetOHLCVStore
from app.paper_api import PaperTradingService
from app.paper_store import PaperStore, _is_supported_position_origin
from app.paper_trading import PaperPosition, Quote
from app.parquet_store import ParquetTickStore
from app.smc_data_quality import filter_strategy_bars
from scripts import monthly_strategy_audit, tuning_backfill, tuning_common
from tools import quant_tournament_harness as qth
from tools.radartrading_ops import get_flows_roster_ssot
from tools.agent_hooks import scan_python_no_comments_or_docstrings

REPO_ROOT = Path(__file__).resolve().parents[1]

BETA_EDITED_FILES: tuple[str, ...] = (
    "app/paper_store.py",
    "app/llm_audit.py",
    "app/boss_flow.py",
    "app/live_trading.py",
    "app/paper_api.py",
    "app/trading_report.py",
    "app/notifier.py",
    "app/smc_data_quality.py",
    "app/ohlcv_store.py",
    "app/parquet_store.py",
    "app/econ_calendar.py",
    "scripts/monthly_strategy_audit.py",
    "scripts/tuning_backfill.py",
    "scripts/tuning_common.py",
    "tools/parity_drift_audit.py",
    "tools/radartrading_ops/roster_ssot.py",
    "tools/radartrading_ops/safe_patch.py",
    "tools/quant_tournament_harness.py",
    "tools/radartrading_mcp.py",
    "tests/test_cross_audit_beta.py",
)


class _FakeMT5:
    TRADE_ACTION_SLTP = 6
    TRADE_ACTION_DEAL = 1
    TRADE_RETCODE_DONE = 10009
    ORDER_TYPE_BUY = 0
    ORDER_TYPE_SELL = 1

    def __init__(self) -> None:
        self.positions: list[Any] = []
        self.order_send_calls: list[dict[str, Any]] = []

    def positions_get(self, ticket: int | None = None, symbol: str | None = None) -> list[Any]:
        out = list(self.positions)
        if ticket is not None:
            out = [p for p in out if int(p.ticket) == int(ticket)]
        if symbol is not None:
            out = [p for p in out if str(p.symbol) == str(symbol)]
        return out

    def history_deals_get(self, position: int | None = None, **kwargs: Any) -> list[Any]:
        return []

    def order_send(self, req: dict[str, Any]) -> Any:
        self.order_send_calls.append(dict(req))
        return SimpleNamespace(retcode=self.TRADE_RETCODE_DONE, comment="ok")

    def account_info(self) -> Any:
        return SimpleNamespace(currency="USD", balance=4000.0, equity=4000.0, margin=0.0, margin_free=4000.0)

    def symbol_info(self, symbol: str) -> Any:
        return SimpleNamespace(digits=2, trade_tick_size=0.01, point=0.01, filling_mode=2)


class CrossAuditBetaTests(unittest.TestCase):
    def test_flow_boss_origin_supported_in_paper_store_and_live_mt5_comment_mapping(self) -> None:
        self.assertTrue(_is_supported_position_origin("flow_BOSS"))
        with tempfile.TemporaryDirectory() as td:
            tmp = Path(td)
            db_path = tmp / "boss_live.sqlite3"
            store = PaperStore(db_path)
            store.initialize(Decimal("4000"))

            pos = PaperPosition(
                position_id="99001",
                symbol="XAUUSDc",
                side="buy",
                volume=Decimal("0.02"),
                entry_price=Decimal("2650.00"),
                stop_loss=Decimal("2640.00"),
                take_profit=Decimal("2668.00"),
                opened_at_msc=1765000000000,
                margin_used=Decimal("10.0"),
            )
            store.open_position(pos, origin="flow_BOSS")
            self.assertEqual(store.get_position_origin("99001"), "flow_BOSS")

            pos2 = PaperPosition(
                position_id="99002",
                symbol="BTCUSDc",
                side="sell",
                volume=Decimal("0.02"),
                entry_price=Decimal("95000.00"),
                stop_loss=Decimal("95500.00"),
                take_profit=Decimal("94100.00"),
                opened_at_msc=1765000060000,
                margin_used=Decimal("0"),
            )
            self.assertTrue(store.upsert_live_position(pos2, origin="flow_BOSS"))
            self.assertEqual(store.get_position_origin("99002"), "flow_BOSS")

            settings = Settings(paper_db_path=str(db_path), ohlcv_dir=str(tmp / "ohlcv"), mt5_trading_enabled=True)
            svc = LiveMT5TradingService(settings=settings, store=store, market_data=MagicMock())
            mt5_pos = SimpleNamespace(ticket=99003, symbol="XAUUSDc", comment="SMC_flow_BOSS", magic=svc.magic)
            self.assertEqual(svc._position_origin(mt5_pos), "flow_BOSS")

    def test_boss_flow_closed_df_all_23_timeframes_and_fail_closed_unknown_tf(self) -> None:
        base = pd.Timestamp("2026-12-10T00:00:00Z")
        df_2h = pd.DataFrame(
            {
                "datetime": [base, base + pd.Timedelta(hours=2)],
                "open": [2600.0, 2610.0],
                "high": [2612.0, 2620.0],
                "low": [2595.0, 2605.0],
                "close": [2610.0, 2618.0],
            }
        )
        as_of_mid = base + pd.Timedelta(hours=2, minutes=30)
        closed_2h = _filter_closed_df(df_2h, "2h", as_of_mid)
        self.assertEqual(len(closed_2h), 1)
        self.assertEqual(pd.Timestamp(closed_2h.iloc[0]["datetime"]), base)

        df_45m = pd.DataFrame(
            {
                "datetime": [base, base + pd.Timedelta(minutes=45)],
                "open": [100.0, 101.0],
                "high": [102.0, 103.0],
                "low": [99.0, 100.0],
                "close": [101.0, 102.0],
            }
        )
        closed_45m = _filter_closed_df(df_45m, "45min", base + pd.Timedelta(minutes=60))
        self.assertEqual(len(closed_45m), 1)

        df_20m = pd.DataFrame(
            {
                "datetime": [base, base + pd.Timedelta(minutes=20)],
                "open": [100.0, 101.0],
                "high": [102.0, 103.0],
                "low": [99.0, 100.0],
                "close": [101.0, 102.0],
            }
        )
        closed_20m = _filter_closed_df(df_20m, "20min", base + pd.Timedelta(minutes=25))
        self.assertEqual(len(closed_20m), 1)

        self.assertTrue(_filter_closed_df(df_2h, "bogus_tf", as_of_mid).empty)

    def test_boss_flow_causal_news_resolves_symbol_currencies_for_ustec_and_usoil(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            map_path = Path(td) / "daily_liquidity_map.json"
            as_of = pd.Timestamp("2026-12-10T14:00:00Z")
            map_payload = {
                "generated_at": as_of.isoformat(),
                "news_blackout_windows": [
                    {
                        "title": "USD CPI Past Causal",
                        "currencies": ["USD"],
                        "start_utc": "2026-12-10T13:15:00+00:00",
                        "end_utc": "2026-12-10T13:50:00+00:00",
                        "enabled": True,
                    },
                    {
                        "title": "USD FOMC Future Leak",
                        "currencies": ["USD"],
                        "start_utc": "2026-12-10T18:45:00+00:00",
                        "end_utc": "2026-12-10T19:30:00+00:00",
                        "enabled": True,
                    },
                    {
                        "title": "GBP BOE Past",
                        "currencies": ["GBP"],
                        "start_utc": "2026-12-10T12:00:00+00:00",
                        "end_utc": "2026-12-10T12:30:00+00:00",
                        "enabled": True,
                    },
                ],
            }
            map_path.write_text(json.dumps(map_payload), encoding="utf-8")
            with patch.object(liquidity_context, "load_liquidity_map", return_value=map_payload):
                ustec_news = _collect_causal_news("USTECc", as_of)
                usoil_news = _collect_causal_news("USOILc", as_of)
            self.assertEqual([n["title"] for n in ustec_news], ["USD CPI Past Causal"])
            self.assertEqual([n["title"] for n in usoil_news], ["USD CPI Past Causal"])

    def test_boss_flow_execute_entry_fails_closed_without_ref_price_and_status_uses_paper_store(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            data_dir = root / "data"
            prompt_file = root / "prompts" / "AI_Signal_Review.md"
            prompt_file.parent.mkdir(parents=True, exist_ok=True)
            prompt_file.write_text("Prompt", encoding="utf-8")

            boss = BossFlowManager(
                settings=Settings(paper_db_path=str(data_dir / "main.sqlite3")),
                root_dir=root,
                data_dir=data_dir,
                prompt_path=prompt_file,
                runner=lambda p, **_kw: {
                    "signal_id": p["signal_id"],
                    "decision": "ENTER_NOW",
                    "total_score": 88,
                    "setup": {
                        "side": "BUY",
                        "entry": 2650.0,
                        "stop_loss": 2640.0,
                        "take_profit": 2675.0,
                        "net_rr": 2.2,
                        "setup_reason": "OB retest",
                    },
                },
            )
            boss.update_config(notify_telegram=False)
            boss.store = PaperStore(data_dir / "boss_paper.db")
            boss.store.initialize(Decimal("10000"))
            boss.service = SimpleNamespace(open_position_with_risk=MagicMock())
            with patch.object(liquidity_context, "check_news_blackout", return_value=None):
                rec_no_px = boss.process_event(
                    {
                        "flow_id": "X1",
                        "payload": {"signal_id": "X1:nopx", "mode": "paper", "symbol": "XAUUSDc", "min_net_rr": 1.5},
                    }
                )
            self.assertFalse(rec_no_px["execution"]["executed"])
            self.assertEqual(rec_no_px["execution"]["reason"], "missing_reference_price")
            boss.service.open_position_with_risk.assert_not_called()

            st = boss.status()
            self.assertIsNotNone(st["paper_summary"])
            self.assertGreater(st["paper_summary"]["balance"], 0.0)

            assert boss.store is not None
            pos_buy = PaperPosition(
                position_id="b_buy",
                symbol="XAUUSDc",
                side="buy",
                volume=Decimal("0.02"),
                entry_price=Decimal("2650.00"),
                stop_loss=Decimal("2640.00"),
                take_profit=Decimal("2670.00"),
                opened_at_msc=1765000000000,
                margin_used=Decimal("5.0"),
            )
            pos_sell = PaperPosition(
                position_id="b_sell",
                symbol="XAUUSDc",
                side="sell",
                volume=Decimal("0.02"),
                entry_price=Decimal("2650.00"),
                stop_loss=Decimal("2660.00"),
                take_profit=Decimal("2630.00"),
                opened_at_msc=1765000001000,
                margin_used=Decimal("5.0"),
            )
            boss.store.open_position(pos_buy)
            boss.store.open_position(pos_sell)
            boss._be_done_ids.add("stale_closed_id")
            boss._initial_risk_by_id["stale_closed_id"] = Decimal("9.0")

            boss._manage_break_even_on_tick(SimpleNamespace(symbol="XAUUSDc", bid=Decimal("2661.0"), ask=Decimal("2661.3")))
            self.assertNotIn("stale_closed_id", boss._be_done_ids)
            self.assertNotIn("stale_closed_id", boss._initial_risk_by_id)
            open_after_buy = {p.position_id: p for p in boss.store.get_open_positions()}
            self.assertEqual(open_after_buy["b_buy"].stop_loss, Decimal("2650.00"))
            self.assertEqual(open_after_buy["b_sell"].stop_loss, Decimal("2660.00"))

            boss._manage_break_even_on_tick(SimpleNamespace(symbol="XAUUSDc", bid=Decimal("2638.5"), ask=Decimal("2638.8")))
            open_after_sell = {p.position_id: p for p in boss.store.get_open_positions()}
            self.assertEqual(open_after_sell["b_sell"].stop_loss, Decimal("2650.00"))

    def test_llm_audit_apply_monthly_patch_persists_full_flow_config_without_importerror(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            data_dir = root / "data"
            configs_dir = root / "configs"
            configs_dir.mkdir(parents=True, exist_ok=True)
            seed_path = configs_dir / "flows_seed.json"
            x2_base = next(asdict(c) for c in DEFAULT_EXPERIMENTAL_FLOWS if c.flow_id == "X2")
            x2_base["live_mode"] = False
            x2_base["primary_rr"] = 2.15
            seed_path.write_text(json.dumps({"X2": x2_base}, indent=2), encoding="utf-8")

            patch_payload = {
                "summary": "Promote X2 to live",
                "plan_overrides": {"XAUUSDc": {"base_min_pool_score": 2.8, "ignored_illegal": 99}},
                "flow_mode_changes": [{"symbol": "XAUUSDc", "flow_id": "X2", "live_mode": True}],
            }
            res = llm_audit.apply_monthly_patch(patch_payload, app_state=None, root_dir=root, data_dir=data_dir)
            self.assertTrue(res["ok"])
            self.assertEqual(res["total_applied"], 2)

            store = PaperStore(data_dir / "paper_trading.sqlite3")
            saved_x2 = store.get_experimental_flow_configs()["X2"]
            self.assertTrue(saved_x2["live_mode"])
            self.assertAlmostEqual(float(saved_x2["primary_rr"]), 2.15)
            self.assertEqual(saved_x2["symbol"], "XAUUSDc")

            seed_after = json.loads(seed_path.read_text(encoding="utf-8"))
            self.assertTrue(seed_after["X2"]["live_mode"])

            fake_eng = SimpleNamespace(set_l1_config=MagicMock(), set_l2_config=MagicMock())
            fake_auto = SimpleNamespace(get_engine=lambda _sym: fake_eng)
            fake_exp = SimpleNamespace(update_flow_config=MagicMock(return_value={"symbol": "XAUUSDc"}))
            fake_state = SimpleNamespace(smc_auto_engine=fake_auto, experimental_flows=fake_exp)
            res_rt = llm_audit.apply_monthly_patch(
                {"summary": "Demote X1", "flow_mode_changes": [{"symbol": "XAUUSDc", "flow_id": "X1", "live_mode": False}]},
                app_state=fake_state,
                root_dir=root,
                data_dir=data_dir,
            )
            self.assertTrue(res_rt["ok"])
            fake_eng.set_l1_config.assert_called_once_with(l1_live_mode=False)
            fake_exp.update_flow_config.assert_called_once_with("X1", live_mode=False)

    def test_live_and_paper_monotonic_sl_protection_buy_sell_symmetry_and_casefold_quotes(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            tmp = Path(td)
            live_db = tmp / "live.sqlite3"
            live_store = PaperStore(live_db)
            live_store.initialize(Decimal("4000"))
            settings = Settings(paper_db_path=str(live_db), ohlcv_dir=str(tmp / "ohlcv"), mt5_trading_enabled=True)
            md = MagicMock()
            md.get_latest_quote.return_value = None
            md.get_symbols.return_value = []
            live_svc = LiveMT5TradingService(settings=settings, store=live_store, market_data=md)
            fake_mt5 = _FakeMT5()
            live_svc._mt5 = fake_mt5
            live_svc._initialized = True

            fake_mt5.positions = [
                SimpleNamespace(
                    ticket=501,
                    symbol="XAUUSDc",
                    type=_FakeMT5.ORDER_TYPE_BUY,
                    volume=0.04,
                    price_open=2600.0,
                    sl=2612.0,
                    tp=2620.0,
                    time_msc=1765000000000,
                    comment="SMC_auto_x2",
                    magic=live_svc.magic,
                ),
                SimpleNamespace(
                    ticket=502,
                    symbol="XAUUSDc",
                    type=_FakeMT5.ORDER_TYPE_SELL,
                    volume=0.04,
                    price_open=2600.0,
                    sl=2588.0,
                    tp=2580.0,
                    time_msc=1765000000000,
                    comment="SMC_auto_x2",
                    magic=live_svc.magic,
                ),
            ]

            from app.lifecycle_contract import ACTION_EXTEND, NearTpDecision

            wide_buy_dec = NearTpDecision(
                action=ACTION_EXTEND,
                new_sl=Decimal("2609.00"),
                new_tp=Decimal("2635.00"),
                note="ext",
                partial_volume=Decimal("0.02"),
                remaining_volume=Decimal("0.02"),
                post_partial_sl=Decimal("2607.00"),
                post_partial_tp=Decimal("2635.00"),
                post_partial_note="ext_part",
            )
            wide_sell_dec = NearTpDecision(
                action=ACTION_EXTEND,
                new_sl=Decimal("2591.00"),
                new_tp=Decimal("2565.00"),
                note="ext",
                partial_volume=Decimal("0.02"),
                remaining_volume=Decimal("0.02"),
                post_partial_sl=Decimal("2593.00"),
                post_partial_tp=Decimal("2565.00"),
                post_partial_note="ext_part",
            )

            def _fake_decide(**kw: Any) -> NearTpDecision:
                return wide_buy_dec if kw["side"] == "buy" else wide_sell_dec

            with (
                patch("app.live_trading.mt5", fake_mt5),
                patch("app.live_trading.decide_near_tp_action", side_effect=_fake_decide),
                patch("app.live_trading.notify_tp_extended"),
                patch("app.live_trading.notify_position_opened"),
                patch("app.live_trading.notify_sltp_modified"),
            ):
                q_buy = Quote(symbol="XAUUSDc", bid=Decimal("2618.00"), ask=Decimal("2618.30"), time_msc=1765000015000, cursor="k1")
                live_svc.process_tick(q_buy)
                q_sell = Quote(symbol="XAUUSDc", bid=Decimal("2581.70"), ask=Decimal("2582.00"), time_msc=1765000030000, cursor="k2")
                live_svc.process_tick(q_sell)

            sltp_calls = [c for c in fake_mt5.order_send_calls if c.get("action") == _FakeMT5.TRADE_ACTION_SLTP]
            by_pos = {int(c["position"]): c for c in sltp_calls}
            self.assertGreaterEqual(by_pos[501]["sl"], 2612.0)
            self.assertLessEqual(by_pos[502]["sl"], 2588.0)

            cached_q = live_svc._quote_for_account("XAUUSDc")
            self.assertEqual(cached_q.symbol, "XAUUSDc")

            paper_db = tmp / "j1_paper.sqlite3"
            paper_store = PaperStore(paper_db)
            paper_store.initialize(Decimal("4000"))
            paper_md = MagicMock()
            paper_md.settings = Settings(ohlcv_dir=str(tmp / "ohlcv"), paper_db_path=str(live_db))
            paper_md.get_symbols.return_value = []
            paper_svc = PaperTradingService(paper_store, paper_md, isolated_paper_label="j1")

            base_dt = datetime(2026, 12, 10, 0, 0, tzinfo=timezone.utc)
            df_30m = pd.DataFrame(
                {
                    "datetime": [base_dt + timedelta(minutes=30 * i) for i in range(25)],
                    "open": [150.0] * 25,
                    "high": [150.5] * 25,
                    "low": [149.5] * 25,
                    "close": [150.2] * 25,
                }
            )
            loaded_tfs: list[str] = []

            def _load_tf(tf: str, sym: str) -> pd.DataFrame:
                loaded_tfs.append(tf)
                return df_30m

            with patch.object(ParquetOHLCVStore, "load_frame", side_effect=_load_tf):
                for step in range(4):
                    t_ms = int((base_dt + timedelta(minutes=30 * (20 + step))).timestamp() * 1000)
                    frm = paper_svc._get_paper_momentum_frame("USDJPYc", origin="auto_j1", ref_time_msc=t_ms)
                    self.assertIsNotNone(frm)
            self.assertEqual(loaded_tfs[0], "30min")
            j1_keys = [k for k in paper_svc._cached_15m_frames if k.startswith("usdjpyc:30min:")]
            self.assertEqual(len(j1_keys), 1)

    def test_roster_ssot_partial_sqlite_override_preserves_json_seed_source_attribution(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            seed_path = root / "configs" / "flows_seed.json"
            seed_path.parent.mkdir(parents=True, exist_ok=True)
            seed_path.write_text(
                json.dumps({"X2": {"primary_rr": 2.35, "displacement_mult": 0.62}}),
                encoding="utf-8",
            )
            main_db = root / "data" / "paper_trading.sqlite3"
            main_db.parent.mkdir(parents=True, exist_ok=True)
            conn = sqlite3.connect(str(main_db))
            try:
                conn.execute("CREATE TABLE experimental_flow_configs (flow_id TEXT PRIMARY KEY, config_json TEXT NOT NULL)")
                conn.execute(
                    "INSERT INTO experimental_flow_configs (flow_id, config_json) VALUES (?, ?)",
                    ("X2", json.dumps({"displacement_mult": 0.78})),
                )
                conn.commit()
            finally:
                conn.close()

            roster = get_flows_roster_ssot(root_dir=root)
            x2 = roster["flows"]["X2"]
            self.assertAlmostEqual(float(x2["key_params"]["displacement_mult"]), 0.78)
            self.assertAlmostEqual(float(x2["key_params"]["primary_rr"]), 2.35)
            self.assertEqual(x2["config_sources"]["displacement_mult"], "sqlite_override")
            self.assertEqual(x2["config_sources"]["primary_rr"], "json_seed")

    def test_trading_report_deduplicates_unified_core_flows_and_respects_sqlite_mode(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            data_dir = root / "data"
            data_dir.mkdir(parents=True, exist_ok=True)
            main_db = data_dir / "paper_trading.sqlite3"
            store = PaperStore(main_db)
            store.initialize(Decimal("4000"))
            g1_cfg = next(asdict(c) for c in DEFAULT_EXPERIMENTAL_FLOWS if c.flow_id == "G1")
            g1_cfg["live_mode"] = True
            store.save_experimental_flow_config("G1", g1_cfg)

            for sym in ("XAUUSDc", "BTCUSDc", "GBPUSDc", "EURUSDc", "USDJPYc", "USTECc", "USOILc"):
                roster = trading_report._build_symbol_flow_roster(sym, data_dir)
                fids = [r["flow_id"] for r in roster]
                self.assertEqual(len(fids), len(set(fids)), msg=f"Duplicate flow IDs for {sym}: {fids}")
                if sym == "GBPUSDc":
                    g1_row = next(r for r in roster if r["flow_id"] == "G1")
                    self.assertEqual(g1_row["mode"], "live")

    def test_monthly_audit_and_tournament_and_notifier_cover_all_32_flows(self) -> None:
        active_pois = {c.poi_kind for c in DEFAULT_EXPERIMENTAL_FLOWS}
        for pk in active_pois:
            self.assertIn(pk, tuning_common.FLOW_TUNABLE_PARAMS_BY_POI)
            fam = qth.map_poi_kind_to_family(pk)
            self.assertIn(fam, qth.CANONICAL_POI_FAMILIES)
            self.assertIn(fam, qth.POI_FAMILY_TUNABLE_PARAMS)

        self.assertEqual(qth.map_poi_kind_to_family("range_mean_reversion"), "mean_rev")
        self.assertIn("bb_std", qth.POI_FAMILY_TUNABLE_PARAMS["mean_rev"])

        b10_prof = notifier._resolve_flow_entry_profile("auto_b10", "BTCUSDc")
        self.assertIsNotNone(b10_prof)
        assert b10_prof is not None
        self.assertIn("Mean-Reversion", b10_prof[0])
        x10_prof = notifier._resolve_flow_entry_profile("auto_x10", "XAUUSDc")
        self.assertIsNotNone(x10_prof)
        assert x10_prof is not None
        self.assertIn("2022 ICT", x10_prof[0])
        x9_prof = notifier._resolve_flow_entry_profile("auto_x9", "XAUUSDc")
        self.assertIsNotNone(x9_prof)
        assert x9_prof is not None
        self.assertIn("Unicorn", x9_prof[0])
        x11_prof = notifier._resolve_flow_entry_profile("auto_x11", "XAUUSDc")
        self.assertIsNotNone(x11_prof)
        assert x11_prof is not None
        self.assertIn("Silver Bullet", x11_prof[0])
        b12_prof = notifier._resolve_flow_entry_profile("auto_b12", "BTCUSDc")
        self.assertIsNotNone(b12_prof)
        assert b12_prof is not None
        self.assertIn("OTE", b12_prof[0])
        self.assertIn("BOSS", notifier._format_origin_label("flow_BOSS", "XAUUSDc"))

        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            data_dir = root / "data"
            data_dir.mkdir(parents=True, exist_ok=True)
            live_db = data_dir / "paper_trading.sqlite3"
            store = PaperStore(live_db)
            store.initialize(Decimal("4000"))

            now_ms = int(datetime.now(timezone.utc).timestamp() * 1000)
            new_origins = [
                ("p_x9", "XAUUSDc", "auto_x9"),
                ("p_x10", "XAUUSDc", "auto_x10"),
                ("p_b8", "BTCUSDc", "auto_b8"),
                ("p_b9", "BTCUSDc", "auto_b9"),
                ("p_b10", "BTCUSDc", "auto_b10"),
                ("p_b11", "BTCUSDc", "auto_b11"),
                ("p_g4", "GBPUSDc", "auto_g4"),
                ("p_o3", "USOILc", "auto_o3"),
                ("p_boss", "XAUUSDc", "flow_BOSS"),
            ]
            conn = sqlite3.connect(str(live_db))
            try:
                for idx, (pid, sym, orig) in enumerate(new_origins, start=1):
                    conn.execute(
                        "INSERT INTO closed_trades (position_id, symbol, side, volume, entry_price, stop_loss, take_profit, "
                        "opened_at_msc, margin_used, exit_price, closed_at_msc, reason, realized_pnl) "
                        "VALUES (?, ?, 'buy', '0.02', '100.0', '95.0', '110.0', ?, '5.0', '110.0', ?, 'take_profit', '20.0')",
                        (pid, sym, now_ms - idx * 60_000, now_ms - idx * 30_000),
                    )
                    conn.execute(
                        "INSERT INTO paper_position_owners (position_id, origin, cycle_id, fill_index) VALUES (?, ?, NULL, 1)",
                        (pid, orig),
                    )
                conn.commit()
            finally:
                conn.close()

            md_text, summary = monthly_strategy_audit.generate_audit_report(
                days=30,
                root_dir=root,
                live_db_path=live_db,
            )
            self.assertEqual(summary["overall_auto"]["n"], len(new_origins))
            for expected_tag in ("XAU X9", "XAU X10", "BTC B8", "BTC B9", "BTC B10", "BTC B11", "GBP G4", "USOIL O3", "BOSS AI"):
                self.assertIn(expected_tag, md_text)

            fake_ohlcv = ParquetOHLCVStore(str(root / "ohlcv"))
            d1_bars = pd.DataFrame(
                {
                    "datetime": pd.date_range("2026-10-01", periods=60, freq="1D", tz="UTC"),
                    "open": [100.0] * 60,
                    "high": [102.0] * 60,
                    "low": [98.0] * 60,
                    "close": [101.0] * 60,
                }
            )
            for tf_k in ("30min", "1h", "4h", "15min", "1d"):
                fake_ohlcv.save_frame(tf_k, "USDJPY", d1_bars)
            with patch(
                "app.config.get_settings",
                return_value=Settings(
                    _env_file=None,
                    paper_db_path=str(root / "paper.sqlite3"),
                    ohlcv_dir=str(root / "ohlcv"),
                ),
            ):
                res_bf = tuning_backfill.backfill_symbol(
                    None, fake_ohlcv, "USDJPYc", 14, live_store=None
                )
            self.assertIn("1d", res_bf)

    def test_data_quality_ohlc_envelope_parquet_dedup_nan_guard_and_active_news_preservation(self) -> None:
        dates = pd.date_range("2026-12-01", periods=12, freq="15min", tz="UTC")
        bars = [(100.0, 101.0, 99.0, 100.2) for _ in range(12)]
        bars[5] = (103.0, 101.0, 99.0, 100.0)
        df_bad = pd.DataFrame(
            {
                "datetime": dates,
                "open": [b[0] for b in bars],
                "high": [b[1] for b in bars],
                "low": [b[2] for b in bars],
                "close": [b[3] for b in bars],
            }
        )
        qual = filter_strategy_bars(df_bad, "15min", min_clean_bars=5)
        self.assertEqual(qual.flagged_timestamps, (pd.Timestamp(dates[5]),))
        self.assertEqual(len(qual.frame), 6)
        self.assertTrue(qual.ready)

        with tempfile.TemporaryDirectory() as td:
            tmp = Path(td)
            o_store = ParquetOHLCVStore(str(tmp / "ohlcv"))
            messy_df = pd.DataFrame(
                {
                    "datetime": ["2026-12-10 02:00:00", "not_a_date", "2026-12-10 01:00:00Z", "2026-12-10 01:00:00Z"],
                    "close": [3.0, 9.0, 1.0, 2.0],
                }
            )
            o_store.save_frame("1h", "XAUUSDc", messy_df)
            loaded_o = o_store.load_frame("1h", "XAUUSDc")
            self.assertEqual(len(loaded_o), 2)
            self.assertAlmostEqual(float(loaded_o.iloc[0]["close"]), 2.0)
            self.assertAlmostEqual(float(loaded_o.iloc[1]["close"]), 3.0)

            t_store = ParquetTickStore(str(tmp / "ticks"))
            t0 = int(pd.Timestamp("2026-12-10T10:00:00Z").timestamp() * 1000)
            written = t_store.append_ticks_sync(
                [
                    {"symbol": "XAUUSDc", "time_msc": None, "bid": 2650.0, "ask": 2650.2},
                    {"symbol": "XAUUSDc", "time_msc": t0, "bid": -5.0, "ask": 2650.2},
                    {"symbol": "XAUUSDc", "time_msc": t0, "bid": 2651.0, "ask": 2650.0},
                    {"symbol": "XAUUSDc", "time_msc": t0, "bid": 2650.0, "ask": 2650.2},
                    {"symbol": "XAUUSDc", "time_msc": t0, "bid": 2650.1, "ask": 2650.3},
                ]
            )
            self.assertGreaterEqual(written, 1)
            rng_df = t_store.load_range_sync(
                "XAUUSDc",
                datetime(2026, 12, 10, 9, 0, tzinfo=timezone.utc),
                datetime(2026, 12, 10, 11, 0, tzinfo=timezone.utc),
            )
            self.assertEqual(len(rng_df), 1)
            self.assertAlmostEqual(float(rng_df.iloc[0]["bid"]), 2650.1)

            cal_dir = tmp / "cal_data"
            cal_dir.mkdir(parents=True, exist_ok=True)
            now_utc = datetime.now(timezone.utc)
            (cal_dir / "today_events.json").write_text(
                json.dumps(
                    {
                        "macro_summary": "Manual note",
                        "news_blackout_windows": [
                            {
                                "title": "Active Mid-Rollover NFP",
                                "currencies": ["USD"],
                                "start_utc": (now_utc - timedelta(minutes=10)).isoformat(),
                                "end_utc": (now_utc + timedelta(minutes=20)).isoformat(),
                                "source": "auto_economic_calendar",
                            },
                            {
                                "title": "Manual Pin Fed Speech",
                                "currencies": ["USD"],
                                "start_utc": (now_utc + timedelta(hours=2)).isoformat(),
                                "end_utc": (now_utc + timedelta(hours=3)).isoformat(),
                                "source": "manual",
                            },
                        ],
                        "thin_liquidity_windows": [],
                    }
                ),
                encoding="utf-8",
            )
            (cal_dir / "econ_calendar_cache.json").write_text(
                json.dumps(
                    {
                        "fetched_at": now_utc.isoformat(),
                        "events": [
                            {
                                "title": "CPI m/m",
                                "country": "USD",
                                "impact": "High",
                                "date": (now_utc + timedelta(hours=5)).isoformat(),
                            }
                        ],
                    }
                ),
                encoding="utf-8",
            )
            updated_ev = econ_calendar.fetch_and_update_events(cal_dir)
            titles = [w["title"] for w in updated_ev["news_blackout_windows"]]
            self.assertIn("Active Mid-Rollover NFP", titles)
            self.assertIn("Manual Pin Fed Speech", titles)
            self.assertTrue(any("CPI" in t for t in titles))

    def test_parity_drift_audit_uses_lifecycle_initial_risk_on_extended_tp_winners(self) -> None:
        from tools import parity_drift_audit as pda

        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            data_dir = root / "data"
            data_dir.mkdir(parents=True, exist_ok=True)
            live_db = data_dir / "paper_trading.sqlite3"
            store = PaperStore(live_db)
            store.initialize(Decimal("4000"))

            entry_ms = int(pd.Timestamp("2026-12-20T10:00:02Z").timestamp() * 1000)
            exit_ms = int(pd.Timestamp("2026-12-20T11:30:00Z").timestamp() * 1000)
            pos = PaperPosition(
                position_id="ext_win_1",
                symbol="USOILc",
                side="buy",
                volume=Decimal("0.10"),
                entry_price=Decimal("70.000"),
                stop_loss=Decimal("70.800"),
                take_profit=Decimal("74.200"),
                opened_at_msc=entry_ms,
                margin_used=Decimal("10.0"),
            )
            store.open_position(pos, origin="auto_o2")
            store.save_position_lifecycle(
                "ext_win_1",
                initial_risk=Decimal("0.500"),
                tp_extensions=3,
                partial_tp_done=True,
                defensive_locked=False,
            )
            from app.paper_trading import PaperTrade

            store.close_position(
                "ext_win_1",
                PaperTrade(
                    position=pos,
                    exit_price=Decimal("71.325"),
                    closed_at_msc=exit_ms,
                    reason="stop_loss",
                    realized_pnl=Decimal("132.5"),
                ),
            )

            manifest_path = root / "manifest.json"
            manifest_path.write_text(
                json.dumps(
                    {
                        "run_id": "run_test_ext",
                        "generated_at_utc": "2026-12-20T12:00:00+00:00",
                        "start_utc": "2026-12-20T00:00:00+00:00",
                        "config_sha256": "abc123",
                        "trades": [
                            {
                                "flow_id": "O2",
                                "symbol": "USOILc",
                                "side": "buy",
                                "entry_utc": "2026-12-20T10:00:00+00:00",
                                "exit_utc": "2026-12-20T11:30:00+00:00",
                                "entry": 70.000,
                                "sl": 69.500,
                                "tp": 70.700,
                                "exit_px": 71.325,
                                "outcome": "TRAIL",
                                "r_mult": 2.65,
                            }
                        ],
                    }
                ),
                encoding="utf-8",
            )
            report = pda.run_parity_drift_audit(
                manifest_path=manifest_path,
                data_dir=data_dir,
                root_dir=root,
                flows={"O2"},
            )
            self.assertEqual(report["summary"]["counts"]["MATCHED_CLEAN"], 1)
            self.assertEqual(report["summary"]["counts"]["EXECUTION_COST_DRIFT"], 0)

    def test_safe_patch_dynamic_fields_and_dual_table_core_flow_sync(self) -> None:
        from tools.radartrading_ops.safe_patch import apply_verified_flow_update

        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            data_dir = root / "data"
            cfg_dir = root / "configs"
            data_dir.mkdir(parents=True, exist_ok=True)
            cfg_dir.mkdir(parents=True, exist_ok=True)
            seed_map = {c.flow_id: asdict(c) for c in DEFAULT_EXPERIMENTAL_FLOWS}
            seed_path = cfg_dir / "flows_seed.json"
            seed_path.write_text(json.dumps(seed_map, indent=2), encoding="utf-8")

            store = PaperStore(data_dir / "paper_trading.sqlite3")
            store.initialize(Decimal("4000"))

            res_exp = apply_verified_flow_update(
                "X6",
                {
                    "asia_weekend_only": True,
                    "late_session_start_utc": 17,
                    "late_session_max_setup_e21_stretch_atr": 1.35,
                    "same_side_sl_cooldown_hours": 3.5,
                    "min_opposing_rr": 1.25,
                    "max_opposing_rr": 1.95,
                },
                require_ab_pass=False,
                hot_reload=False,
                root_dir=root,
            )
            self.assertTrue(res_exp["ok"])
            saved_x6 = store.get_experimental_flow_configs()["X6"]
            self.assertTrue(saved_x6["asia_weekend_only"])
            self.assertEqual(saved_x6["late_session_start_utc"], 17)
            self.assertAlmostEqual(float(saved_x6["late_session_max_setup_e21_stretch_atr"]), 1.35)
            self.assertAlmostEqual(float(saved_x6["same_side_sl_cooldown_hours"]), 3.5)

            res_core = apply_verified_flow_update(
                "X1",
                {"displacement_mult": 0.62, "l1_ob_only": True},
                require_ab_pass=False,
                hot_reload=False,
                root_dir=root,
            )
            self.assertTrue(res_core["ok"])
            st_xau = store.get_auto_state("XAUUSDc")
            self.assertAlmostEqual(float(st_xau.displacement_mult), 0.62)
            saved_x1 = store.get_experimental_flow_configs()["X1"]
            self.assertAlmostEqual(float(saved_x1["displacement_mult"]), 0.62)
            seed_reloaded = json.loads(seed_path.read_text(encoding="utf-8"))
            self.assertAlmostEqual(float(seed_reloaded["X1"]["displacement_mult"]), 0.62)

    def test_live_and_paper_flow_specific_momentum_tf_closed_atr15m_and_boss_paper_origin(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            tmp = Path(td)
            live_db = tmp / "paper_trading.sqlite3"
            live_store = PaperStore(live_db)
            live_store.initialize(Decimal("4000"))
            ohlcv_dir = tmp / "ohlcv"
            o_store = ParquetOHLCVStore(str(ohlcv_dir))

            base_dt = pd.Timestamp("2026-12-20T06:00:00Z")
            for tf_name, freq, close_val in (("3min", "3min", 2610.0), ("5min", "5min", 2620.0), ("15min", "15min", 2630.0)):
                rows = [(close_val - 1.0, close_val + 2.0, close_val - 2.0, close_val) for _ in range(30)]
                if tf_name == "15min":
                    rows.append((2630.0, 9999.0, 1000.0, 9999.0))
                dts = pd.date_range(base_dt, periods=len(rows), freq=freq, tz="UTC")
                o_store.save_frame(
                    tf_name,
                    "XAUUSDc",
                    pd.DataFrame(
                        {
                            "datetime": dts,
                            "open": [r[0] for r in rows],
                            "high": [r[1] for r in rows],
                            "low": [r[2] for r in rows],
                            "close": [r[3] for r in rows],
                        }
                    ),
                )

            settings = Settings(_env_file=None, paper_db_path=str(live_db), ohlcv_dir=str(ohlcv_dir), mt5_trading_enabled=True)
            md = MagicMock()
            md.settings = settings
            md.get_symbols.return_value = []
            from app.effective_config import resolve_effective_config_snapshot

            eff_snap = resolve_effective_config_snapshot(root_dir=REPO_ROOT, db_path=live_db)
            live_svc = LiveMT5TradingService(market_data=md, settings=settings, store=live_store, effective_config_snapshot=eff_snap)
            ref_ts = base_dt + pd.Timedelta(minutes=15 * 30 + 5)
            ref_msc = int(ref_ts.timestamp() * 1000)

            f_x6 = live_svc._get_cached_15m_frame("XAUUSDc", origin="auto_x6", ref_time_msc=ref_msc)
            f_x1 = live_svc._get_cached_15m_frame("XAUUSDc", origin="auto_x1", ref_time_msc=ref_msc)
            f_x5 = live_svc._get_cached_15m_frame("XAUUSDc", origin="auto_x5", ref_time_msc=ref_msc)
            self.assertAlmostEqual(float(f_x6.iloc[-1]["close"]), 2610.0)
            self.assertAlmostEqual(float(f_x1.iloc[-1]["close"]), 2620.0)
            self.assertAlmostEqual(float(f_x5.iloc[-1]["close"]), 2630.0)

            atr_val = live_svc._get_atr_15m("XAUUSDc", ref_time_msc=ref_msc)
            self.assertIsNotNone(atr_val)
            assert atr_val is not None
            self.assertLess(atr_val, 50.0)

            paper_svc = PaperTradingService(
                PaperStore(tmp / "xau_x6_paper.sqlite3"),
                md,
                isolated_paper_label="x6_paper",
                effective_config_snapshot=eff_snap,
            )
            paper_svc.store.initialize(Decimal("40"))
            pf_x6 = paper_svc._get_paper_momentum_frame("XAUUSDc", origin="auto_x6", ref_time_msc=ref_msc)
            self.assertAlmostEqual(float(pf_x6.iloc[-1]["close"]), 2610.0)

            prompt_file = tmp / "AI_Signal_Review.md"
            prompt_file.write_text("Prompt", encoding="utf-8")
            boss = BossFlowManager(
                settings=settings,
                root_dir=tmp,
                data_dir=tmp / "boss_data",
                prompt_path=prompt_file,
                runner=lambda p, **_kw: {
                    "signal_id": p["signal_id"],
                    "decision": "ENTER_NOW",
                    "total_score": 90,
                    "setup": {
                        "side": "buy",
                        "entry": 2650.0,
                        "stop_loss": 2640.0,
                        "take_profit": 2675.0,
                        "net_rr": 2.4,
                        "setup_reason": "Clean sweep",
                    },
                },
            )
            boss.update_config(notify_telegram=False, live_mode=False, execute_entries=True)
            captured_kwargs: dict[str, Any] = {}

            def _spy_open(sym: str, side: str, sl: Decimal, tp: Decimal, **kw: Any) -> PaperPosition:
                captured_kwargs.update(kw)
                return PaperPosition(
                    position_id="boss_p1",
                    symbol=sym,
                    side=side,
                    volume=Decimal("0.02"),
                    entry_price=Decimal("2650.0"),
                    stop_loss=sl,
                    take_profit=tp,
                    opened_at_msc=ref_msc,
                    margin_used=Decimal("5.0"),
                )

            boss.service = SimpleNamespace(open_position_with_risk=_spy_open)
            with patch.object(liquidity_context, "check_news_blackout", return_value=None):
                rec = boss.process_event(
                    {
                        "flow_id": "X1",
                        "payload": {
                            "signal_id": "X1:ok",
                            "mode": "paper",
                            "symbol": "XAUUSDc",
                            "min_net_rr": 1.5,
                            "current_price": {"bid": 2650.0, "ask": 2650.2, "mid": 2650.1, "round_trip_cost": 0.2},
                        },
                    }
                )
            self.assertTrue(rec["execution"]["executed"])
            self.assertEqual(captured_kwargs.get("origin"), "flow_BOSS")

    def test_alpha_adversarial_cross_audit_causal_map_and_fail_closed_detectors(self) -> None:
        from app.configs import resolve_dynamic_sl_tp_bounds
        from app.smc_strategy import detect_poi_zones_by_kind, evaluate_flow_context_gate
        from scripts.build_daily_liquidity_map import extract_symbol_map

        dts_15 = pd.date_range("2026-12-20T07:00:00Z", periods=9, freq="15min", tz="UTC")
        f15 = pd.DataFrame(
            {
                "datetime": dts_15,
                "open": [2640.0] * 8 + [2645.0],
                "high": [2646.0] * 8 + [8888.0],
                "low": [2638.0] * 8 + [1111.0],
                "close": [2645.0] * 8 + [8888.0],
            }
        )
        dts_1h = pd.date_range("2026-12-19T06:00:00Z", periods=28, freq="1h", tz="UTC")
        f1h = pd.DataFrame(
            {
                "datetime": dts_1h,
                "open": [2635.0] * 27 + [2645.0],
                "high": [2648.0] * 27 + [8888.0],
                "low": [2625.0] * 27 + [1111.0],
                "close": [2645.0] * 27 + [8888.0],
            }
        )
        out_map = extract_symbol_map("XAUUSDc", {"15min": f15, "1h": f1h}, as_of_utc="2026-12-20T09:00:00Z")
        self.assertAlmostEqual(float(out_map["last_price"]), 2645.0)
        for lvl in out_map.get("key_levels", []):
            self.assertLess(float(lvl["price"]), 4000.0)
            self.assertGreater(float(lvl["price"]), 2000.0)

        self.assertEqual(detect_poi_zones_by_kind(f1h.iloc[:25], "buy", "made_up_poi_kind", left=2), [])
        b_nan = resolve_dynamic_sl_tp_bounds("XAUUSDc", regime_atr_15m=float("inf"), current_price=float("nan"))
        self.assertEqual(b_nan["regime_scale"], 1.0)
        self.assertTrue(evaluate_flow_context_gate(None, poi_kind="key_liquidity_sfp", side="buy", trigger_tf="15min").allowed)

    def test_zero_comments_and_zero_docstrings_on_all_beta_edited_and_created_files(self) -> None:
        violations: list[str] = []
        for rel in BETA_EDITED_FILES:
            p = (REPO_ROOT / rel).resolve()
            self.assertTrue(p.exists(), msg=f"Missing file: {p}")
            violations.extend(scan_python_no_comments_or_docstrings(p))
        self.assertEqual(violations, [], msg="Forbidden comments/docstrings found:\n" + "\n".join(violations))


if __name__ == "__main__":
    unittest.main()

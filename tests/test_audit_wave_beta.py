from __future__ import annotations

from datetime import datetime, timedelta, timezone
from decimal import Decimal
import json
from pathlib import Path
import tempfile
import threading
from types import SimpleNamespace
import unittest
from unittest.mock import MagicMock, patch

from app import bridge_api, econ_calendar, liquidity_context, plan_api
from app.boss_flow import BossFlowManager, _extract_json_object
from app.config import Settings
from app.config_ledger import (
    append_config_ledger_entry,
    read_config_ledger,
    reconstruct_pit_config_at_msc,
)
from app.lifecycle_contract import ACTION_EXTEND, NearTpDecision
from app.live_trading import LiveMT5TradingService
from app.llm_audit import apply_monthly_patch
from app.paper_api import PaperTradingService
from app.paper_store import PaperStore
from app.paper_trading import PaperPosition, PaperTradingError, Quote, SymbolSpec
from app.position_close_review import _extract_close_review_json


def _xau_spec() -> SymbolSpec:
    return SymbolSpec(
        symbol="XAUUSDc",
        digits=2,
        tick_size=Decimal("0.01"),
        volume_min=Decimal("0.01"),
        volume_max=Decimal("50.00"),
        volume_step=Decimal("0.01"),
        contract_size=Decimal("100"),
        currency_base="XAU",
        currency_profit="USD",
        currency_margin="USD",
        trade_calc_mode=2,
    )


class _FakeMarketData:
    def __init__(self, quote: Quote | None = None, spec: SymbolSpec | None = None) -> None:
        self._quote = quote
        self._spec = spec or _xau_spec()
        self.connected = True
        self.settings = None

    def set_quote(self, quote: Quote) -> None:
        self._quote = quote

    def get_latest_quote(self, symbol: str) -> Quote | None:
        if self._quote is not None and self._quote.symbol.casefold() == symbol.casefold():
            return self._quote
        return None

    def get_quote_age_seconds(self, symbol: str) -> float:
        return 0.2

    def get_symbols(self) -> list[SymbolSpec]:
        return [self._spec]

    def get_symbol_specs(self) -> list[SymbolSpec]:
        return [self._spec]

    def set_watchlist(self, symbols: set[str]) -> None:
        return None


class BetaWaveConfigLedgerAndMonthlyPatchTests(unittest.TestCase):
    def test_config_ledger_sentinel_handles_literal_missing_string_and_pit_restore(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            ledger_file = Path(td) / "tuning" / "config_ledger.jsonl"
            t1 = datetime(2026, 6, 10, 8, 0, 0, tzinfo=timezone.utc)
            t2 = datetime(2026, 6, 10, 9, 0, 0, tzinfo=timezone.utc)

            rec_noop = append_config_ledger_entry(
                flow_id="X1",
                symbol="XAUUSDc",
                old_cfg={"symbol": "XAUUSDc", "tag": "<missing>"},
                new_cfg={"symbol": "XAUUSDc", "tag": "<missing>"},
                actor="unit_test",
                ledger_path=ledger_file,
                now_utc=t1,
            )
            self.assertIsNone(rec_noop)

            rec_add = append_config_ledger_entry(
                flow_id="X1",
                symbol="XAUUSDc",
                old_cfg={"symbol": "XAUUSDc", "live_mode": False},
                new_cfg={"symbol": "XAUUSDc", "live_mode": True, "tag": "<missing>"},
                actor="unit_test",
                ledger_path=ledger_file,
                dedupe_window_sec=0.0,
                now_utc=t1,
            )
            self.assertIsNotNone(rec_add)
            assert rec_add is not None
            self.assertIn("tag", rec_add["changed_keys"])
            self.assertFalse(rec_add["changes"]["tag"]["old_present"])

            rec_del = append_config_ledger_entry(
                flow_id="X1",
                symbol="XAUUSDc",
                old_cfg={"symbol": "XAUUSDc", "live_mode": True, "tag": "<missing>"},
                new_cfg={"symbol": "XAUUSDc", "live_mode": True},
                actor="unit_test",
                ledger_path=ledger_file,
                dedupe_window_sec=0.0,
                now_utc=t2,
            )
            self.assertIsNotNone(rec_del)

            rows = read_config_ledger(ledger_path=ledger_file, flow_id="X1")
            self.assertEqual(len(rows), 2)

            before_t1_msc = int(t1.timestamp() * 1000) - 500
            mid_msc = int(t1.timestamp() * 1000) + 500
            current_cfg = {"symbol": "XAUUSDc", "live_mode": True}

            pit_mid = reconstruct_pit_config_at_msc(current_cfg, rows, mid_msc, flow_id="X1")
            self.assertEqual(pit_mid.get("tag"), "<missing>")
            self.assertTrue(pit_mid["live_mode"])

            pit_before = reconstruct_pit_config_at_msc(current_cfg, rows, before_t1_msc, flow_id="X1")
            self.assertNotIn("tag", pit_before)
            self.assertFalse(pit_before["live_mode"])

    def test_apply_monthly_patch_records_ledger_and_preserves_initial_seed_backup(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            data_dir = root / "data"
            configs_dir = root / "configs"
            data_dir.mkdir(parents=True, exist_ok=True)
            configs_dir.mkdir(parents=True, exist_ok=True)

            initial_seed = {
                "X1": {
                    "flow_id": "X1",
                    "symbol": "XAUUSDc",
                    "live_mode": False,
                    "trigger_tf": "15min",
                    "setup_tf": "1h",
                    "macro_tf": "4h",
                },
                "X5": {
                    "flow_id": "X5",
                    "symbol": "XAUUSDc",
                    "live_mode": True,
                    "trigger_tf": "5min",
                    "setup_tf": "15min",
                    "macro_tf": "1h",
                },
            }
            seed_path = configs_dir / "flows_seed.json"
            seed_path.write_text(json.dumps(initial_seed, indent=2), encoding="utf-8")

            patch_payload = {
                "summary": "Promote X1 and demote X5",
                "plan_overrides": {"XAUUSDc": {"base_min_pool_score": 2.9}},
                "flow_mode_changes": [
                    {"symbol": "XAUUSDc", "flow_id": "X1", "live_mode": True},
                    {"symbol": "XAUUSDc", "flow_id": "X5", "live_mode": False},
                ],
            }

            with (
                patch("tools.radartrading_ops.roster_ssot.check_open_positions_for_flow", return_value=[]),
                patch("tools.agent_bus.find_blocking_locks", return_value=[]),
            ):
                res = apply_monthly_patch(patch_payload, root_dir=root, data_dir=data_dir)

            self.assertTrue(res["ok"])
            self.assertEqual(len(res["applied_flow_mode_changes"]), 2)

            ledger_rows = read_config_ledger(data_dir_or_db=data_dir)
            flows_logged = {r["flow"]: r for r in ledger_rows}
            self.assertIn("X1", flows_logged)
            self.assertIn("X5", flows_logged)
            self.assertEqual(
                flows_logged["X1"]["changes"]["live_mode"],
                {"old": False, "new": True},
            )
            self.assertEqual(
                flows_logged["X5"]["changes"]["live_mode"],
                {"old": True, "new": False},
            )
            self.assertEqual(flows_logged["X1"]["actor"], "monthly_audit_approve")

            backups = list((data_dir / "tuning" / "backups").glob("flows_seed_*.json"))
            self.assertEqual(len(backups), 1)
            backed_up_obj = json.loads(backups[0].read_text(encoding="utf-8"))
            self.assertFalse(backed_up_obj["X1"]["live_mode"])
            self.assertTrue(backed_up_obj["X5"]["live_mode"])

            updated_seed = json.loads(seed_path.read_text(encoding="utf-8"))
            self.assertTrue(updated_seed["X1"]["live_mode"])
            self.assertFalse(updated_seed["X5"]["live_mode"])

            with (
                patch("tools.radartrading_ops.roster_ssot.check_open_positions_for_flow", return_value=[]),
                patch("tools.agent_bus.find_blocking_locks", return_value=[]),
            ):
                apply_monthly_patch(
                    {
                        "summary": "Noop repeat",
                        "plan_overrides": {},
                        "flow_mode_changes": [{"symbol": "XAUUSDc", "flow_id": "X1", "live_mode": True}],
                    },
                    root_dir=root,
                    data_dir=data_dir,
                )
            ledger_rows_after_noop = read_config_ledger(data_dir_or_db=data_dir)
            self.assertEqual(len(ledger_rows_after_noop), 2)


class BetaWaveBossAndCloseReviewTests(unittest.TestCase):
    def test_malformed_llm_prose_with_extra_braces_and_multiple_fences_parses_cleanly(self) -> None:
        noisy_entry = (
            "Phân tích nhanh cho {XAUUSDc} khung {15m}:\n"
            "```text\n{metadata_hint: invalid}\n```\n"
            "Kết luận cuối:\n"
            '```json\n{"decision": "ENTER_LONG", "total_score": 84, "reason": "Sweep + BOS"}\n```\n'
            "Ghi chú thêm {done}."
        )
        parsed_entry = _extract_json_object(noisy_entry)
        self.assertEqual(parsed_entry["decision"], "ENTER_LONG")
        self.assertEqual(parsed_entry["total_score"], 84)

        noisy_close = (
            "Đánh giá lệnh {ticket=101} trên {X1}: "
            '{"note": "contextual_preface"} -> '
            '{"decision": "CLOSE_NOW", "close_confidence_score": 88, "close_reason": "BOS ngược chiều"}'
        )
        parsed_close = _extract_close_review_json(noisy_close)
        self.assertEqual(parsed_close["decision"], "CLOSE_NOW")
        self.assertEqual(parsed_close["close_confidence_score"], 88)

    def test_boss_break_even_ignores_zero_sl_and_hydrates_initial_risk_for_buy_and_sell(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            tmp_dir = Path(td)
            md = _FakeMarketData()
            boss = BossFlowManager(
                settings=Settings(telegram_bot_token="", telegram_chat_id=""),
                market_data=md,
                data_dir=tmp_dir,
            )
            boss.update_config(enable_break_even=True)
            assert boss.store is not None

            pos_no_sl = PaperPosition(
                position_id="no_sl_sell",
                symbol="XAUUSDc",
                side="sell",
                volume=Decimal("0.02"),
                entry_price=Decimal("2500.00"),
                stop_loss=Decimal("0"),
                take_profit=Decimal("2480.00"),
                opened_at_msc=1_700_000_000_000,
                margin_used=Decimal("10"),
            )
            boss.store.upsert_live_position(pos_no_sl, origin="flow_BOSS")
            q_drop = Quote(
                symbol="XAUUSDc",
                time_msc=1_700_000_010_000,
                bid=Decimal("2494.80"),
                ask=Decimal("2495.00"),
                cursor="1",
            )
            boss._manage_break_even_on_tick(q_drop)
            self.assertNotIn("no_sl_sell", boss._initial_risk_by_id)
            after_no_sl = {p.position_id: p for p in boss.store.get_open_positions()}["no_sl_sell"]
            self.assertEqual(after_no_sl.stop_loss, Decimal("0"))

            pos_buy = PaperPosition(
                position_id="buy_hydrated",
                symbol="XAUUSDc",
                side="buy",
                volume=Decimal("0.02"),
                entry_price=Decimal("2500.00"),
                stop_loss=Decimal("2498.00"),
                take_profit=Decimal("2515.00"),
                opened_at_msc=1_700_000_000_000,
                margin_used=Decimal("10"),
            )
            boss.store.upsert_live_position(pos_buy, origin="flow_BOSS")
            boss.store.save_position_lifecycle("buy_hydrated", initial_risk=Decimal("5.00"))

            q_half_r = Quote(
                symbol="XAUUSDc",
                time_msc=1_700_000_020_000,
                bid=Decimal("2503.00"),
                ask=Decimal("2503.20"),
                cursor="2",
            )
            boss._manage_break_even_on_tick(q_half_r)
            after_half = {p.position_id: p for p in boss.store.get_open_positions()}["buy_hydrated"]
            self.assertEqual(after_half.stop_loss, Decimal("2498.00"))

            q_full_r = Quote(
                symbol="XAUUSDc",
                time_msc=1_700_000_030_000,
                bid=Decimal("2505.10"),
                ask=Decimal("2505.30"),
                cursor="3",
            )
            boss._manage_break_even_on_tick(q_full_r)
            after_full = {p.position_id: p for p in boss.store.get_open_positions()}["buy_hydrated"]
            self.assertEqual(after_full.stop_loss, Decimal("2500.00"))

            boss.stop()

    def test_concurrent_enqueue_close_evaluation_deduplicates_atomically(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            boss = BossFlowManager(
                settings=Settings(telegram_bot_token="", telegram_chat_id=""),
                data_dir=Path(td),
            )
            target = {
                "position_id": "777",
                "flow_id": "X1",
                "mode": "paper",
                "symbol": "XAUUSDc",
                "ltf_tf": "15min",
                "mtf_tf": "1h",
                "htf_tf": "4h",
            }
            barrier = threading.Barrier(8)
            outcomes: list[str] = []
            out_lock = threading.Lock()

            with patch.object(boss, "start", return_value=None):
                def _worker() -> None:
                    barrier.wait()
                    res = boss.enqueue_close_evaluation(target)
                    with out_lock:
                        outcomes.append(res["status"])

                threads = [threading.Thread(target=_worker) for _ in range(8)]
                for t in threads:
                    t.start()
                for t in threads:
                    t.join()

            self.assertEqual(outcomes.count("queued"), 1)
            self.assertEqual(outcomes.count("already_inflight"), 7)
            self.assertEqual(len(boss._pending_jobs), 1)
            boss.stop()

    def test_execute_close_from_review_enforces_safety_gates_and_prevents_double_execute(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            tmp_dir = Path(td)
            quote = Quote(
                symbol="XAUUSDc",
                time_msc=1_717_236_000_000,
                bid=Decimal("2502.00"),
                ask=Decimal("2502.20"),
                cursor="1",
            )
            md = _FakeMarketData(quote)
            boss = BossFlowManager(
                settings=Settings(telegram_bot_token="", telegram_chat_id=""),
                market_data=md,
                data_dir=tmp_dir,
            )
            boss.update_config(min_close_score=70)
            assert boss.service is not None
            boss.service.recovery_complete = True
            pos = boss.service.open_position(
                "XAUUSDc",
                "buy",
                Decimal("0.02"),
                Decimal("2495.00"),
                Decimal("2512.00"),
                origin="flow_BOSS",
            )

            contaminated_rec = {
                "reviewed_at": datetime.now(timezone.utc).isoformat(),
                "status": "ok",
                "review_id": "CLOSE:BOSS:CONTAM",
                "position_id": pos.position_id,
                "flow_id": "BOSS",
                "mode": "paper",
                "symbol": "XAUUSDc",
                "decision": "CLOSE_NOW",
                "close_confidence_score": 91,
                "close_reason": "Contaminated review",
                "review": {
                    "decision": "CLOSE_NOW",
                    "close_confidence_score": 91,
                    "close_reason_code": "STRUCTURE_INVALIDATED",
                    "close_reason": "Contaminated review",
                    "gate_failures": ["stale_quote"],
                    "lookahead_check": {"future_data_found": True},
                },
                "execution": {"closed": False, "pending_confirmation": True},
            }
            boss._append_close_review_record(contaminated_rec)
            with self.assertRaises(ValueError):
                boss.execute_close_from_review("CLOSE:BOSS:CONTAM")
            self.assertEqual(len(boss.store.get_open_positions()), 1)

            valid_rec = {
                "reviewed_at": datetime.now(timezone.utc).isoformat(),
                "status": "ok",
                "review_id": "CLOSE:BOSS:VALID",
                "position_id": pos.position_id,
                "flow_id": "BOSS",
                "mode": "paper",
                "symbol": "XAUUSDc",
                "decision": "CLOSE_NOW",
                "close_confidence_score": 85,
                "close_reason": "Valid structural break",
                "review": {
                    "decision": "CLOSE_NOW",
                    "close_confidence_score": 85,
                    "close_reason_code": "STRUCTURE_INVALIDATED",
                    "close_reason": "Valid structural break",
                    "gate_failures": [],
                    "lookahead_check": {"future_data_found": False},
                },
                "execution": {"closed": False, "pending_confirmation": True},
            }
            boss._append_close_review_record(valid_rec)
            ok_res = boss.execute_close_from_review("CLOSE:BOSS:VALID")
            self.assertEqual(ok_res["status"], "ok")
            self.assertTrue(ok_res["execution"]["closed"])

            with self.assertRaises(ValueError):
                boss.execute_close_from_review("CLOSE:BOSS:VALID")
            boss.stop()

    def test_tail_jsonl_reader_handles_multi_chunk_files_and_deduplicates_latest_update(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            boss = BossFlowManager(
                settings=Settings(telegram_bot_token="", telegram_chat_id=""),
                data_dir=Path(td),
            )
            pad = "x" * 900
            for idx in range(180):
                boss._append_review_record({"signal_id": f"SIG-{idx}", "pad": pad})
                boss._append_close_review_record(
                    {
                        "review_id": f"CREV-{idx}",
                        "status": "pending",
                        "pad": pad,
                    }
                )
            boss._append_close_review_record(
                {
                    "review_id": "CREV-175",
                    "status": "executed",
                    "pad": pad,
                }
            )
            self.assertGreater(boss._reviews_file.stat().st_size, 130_000)

            recent_r = boss.recent_reviews(limit=5)
            self.assertEqual([r["signal_id"] for r in recent_r], ["SIG-179", "SIG-178", "SIG-177", "SIG-176", "SIG-175"])

            recent_c = boss.recent_close_reviews(limit=6)
            by_id = {r["review_id"]: r for r in recent_c}
            self.assertEqual(recent_c[0]["review_id"], "CREV-175")
            self.assertEqual(by_id["CREV-175"]["status"], "executed")
            self.assertEqual(len(recent_c), 6)
            boss.stop()


class BetaWaveLiveAndPaperExecutionTests(unittest.TestCase):
    def _make_live_service(
        self,
        tmp_dir: Path,
        quote: Quote,
        *,
        protect_manual: bool = False,
    ) -> tuple[LiveMT5TradingService, PaperStore, _FakeMarketData]:
        store = PaperStore(tmp_dir / "live.sqlite3")
        store.initialize(initial_balance=Decimal("1000"), leverage=500)
        md = _FakeMarketData(quote)
        settings = Settings(
            telegram_bot_token="",
            telegram_chat_id="",
            protect_manual_positions=protect_manual,
            ohlcv_dir=str(tmp_dir / "ohlcv"),
        )
        svc = LiveMT5TradingService(md, settings, store)
        svc._initialized = True
        svc._specs = {"xauusdc": _xau_spec()}
        return svc, store, md

    def test_live_open_position_and_open_with_risk_reject_non_protective_tp_and_bad_volume(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            quote = Quote(
                symbol="XAUUSDc",
                time_msc=1_717_236_000_000,
                bid=Decimal("2500.00"),
                ask=Decimal("2500.20"),
                cursor="1",
            )
            svc, _store, _md = self._make_live_service(Path(td), quote)
            fake_mt5 = SimpleNamespace(
                ORDER_TYPE_BUY=0,
                ORDER_TYPE_SELL=1,
                TRADE_ACTION_DEAL=1,
                ORDER_TIME_GTC=0,
                ORDER_FILLING_IOC=1,
                TRADE_RETCODE_DONE=10009,
                account_info=MagicMock(return_value=SimpleNamespace(equity=1000.0, balance=1000.0, currency="USD", login=1)),
                symbol_info=MagicMock(return_value=SimpleNamespace(filling_mode=2, trade_tick_size=0.01)),
                positions_get=MagicMock(return_value=[]),
                order_send=MagicMock(),
            )
            with patch("app.live_trading.mt5", fake_mt5), patch.object(svc, "_enforce_live_portfolio_guard"):
                with self.assertRaises(PaperTradingError):
                    svc.open_position_with_risk(
                        "XAUUSDc",
                        "buy",
                        stop_loss=Decimal("2495.00"),
                        take_profit=Decimal("2500.10"),
                        origin="auto_x1",
                    )
                with self.assertRaises(PaperTradingError):
                    svc.open_position_with_risk(
                        "XAUUSDc",
                        "sell",
                        stop_loss=Decimal("2505.00"),
                        take_profit=Decimal("2500.50"),
                        origin="auto_x1",
                    )
                with self.assertRaises(PaperTradingError):
                    svc.open_position(
                        "XAUUSDc",
                        "buy",
                        volume=Decimal("0.005"),
                        stop_loss=Decimal("2495.00"),
                        take_profit=Decimal("2510.00"),
                    )
                with self.assertRaises(PaperTradingError):
                    svc.open_position(
                        "XAUUSDc",
                        "sell",
                        volume=Decimal("0.02"),
                        stop_loss=Decimal("2495.00"),
                        take_profit=Decimal("2490.00"),
                    )
                fake_mt5.order_send.assert_not_called()

    def test_live_partial_close_accepts_retcode_10010_and_manual_positions_stay_isolated(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            quote = Quote(
                symbol="XAUUSDc",
                time_msc=1_717_236_050_000,
                bid=Decimal("2509.50"),
                ask=Decimal("2509.70"),
                cursor="2",
            )
            svc, store, _md = self._make_live_service(Path(td), quote, protect_manual=False)

            auto_mt5_pos = SimpleNamespace(
                ticket=501,
                symbol="XAUUSDc",
                type=0,
                volume=0.10,
                price_open=2500.00,
                sl=2495.0000000000005,
                tp=2510.0000000000005,
                magic=svc.magic,
                comment="SMC_auto_x1",
                time_msc=1_717_236_000_000,
            )
            manual_mt5_pos = SimpleNamespace(
                ticket=502,
                symbol="XAUUSDc",
                type=0,
                volume=0.10,
                price_open=2500.00,
                sl=2495.00,
                tp=2510.00,
                magic=0,
                comment="SMC_manual",
                time_msc=1_717_236_000_000,
            )

            orders_sent: list[dict] = []

            def _fake_order_send(req: dict):
                orders_sent.append(dict(req))
                if req.get("comment") == "SMC_partial_tp1":
                    return SimpleNamespace(retcode=10010, volume=0.03, comment="Partial fill")
                return SimpleNamespace(retcode=10009, comment="Done")

            fake_mt5 = SimpleNamespace(
                ORDER_TYPE_BUY=0,
                ORDER_TYPE_SELL=1,
                TRADE_ACTION_DEAL=1,
                TRADE_ACTION_SLTP=6,
                ORDER_TIME_GTC=0,
                ORDER_FILLING_IOC=1,
                TRADE_RETCODE_DONE=10009,
                TRADE_RETCODE_DONE_PARTIAL=10010,
                positions_get=MagicMock(return_value=[auto_mt5_pos, manual_mt5_pos]),
                order_send=MagicMock(side_effect=_fake_order_send),
                symbol_info=MagicMock(return_value=SimpleNamespace(filling_mode=2, trade_tick_size=0.01)),
            )
            forced_decision = NearTpDecision(
                action=ACTION_EXTEND,
                new_sl=Decimal("2502.00"),
                new_tp=Decimal("2515.00"),
                note="ext",
                partial_volume=Decimal("0.05"),
                remaining_volume=Decimal("0.05"),
                post_partial_sl=Decimal("2503.00"),
                post_partial_tp=Decimal("2516.00"),
                post_partial_note="post_part_ext",
            )

            with (
                patch("app.live_trading.mt5", fake_mt5),
                patch("app.live_trading.check_break_even_trigger", return_value=(False, None)),
                patch("app.live_trading.liquidity_context.check_pre_news_shield", return_value=(False, None, "")),
                patch("app.live_trading.decide_near_tp_action", return_value=forced_decision),
                patch("app.live_trading.notify_sltp_modified") as mock_sltp_mod,
                patch("app.live_trading.notify_tp_extended") as mock_tp_ext,
                patch("app.live_trading.notify_position_opened"),
            ):
                svc.process_tick(quote)
                auto_mt5_pos.volume = 0.07
                auto_mt5_pos.sl = 2503.0000000000005
                auto_mt5_pos.tp = 2516.0000000000005
                q_next = Quote(
                    symbol="XAUUSDc",
                    time_msc=1_717_236_055_000,
                    bid=Decimal("2509.60"),
                    ask=Decimal("2509.80"),
                    cursor="3",
                )
                svc.process_tick(q_next)

            mock_sltp_mod.assert_not_called()
            mock_tp_ext.assert_called_once()
            self.assertEqual(mock_tp_ext.call_args.kwargs["partial_closed_vol"], Decimal("0.03"))
            self.assertEqual(mock_tp_ext.call_args.kwargs["remaining_vol"], Decimal("0.07"))

            manual_orders = [r for r in orders_sent if r.get("position") == 502]
            self.assertEqual(manual_orders, [])

            open_db = {p.position_id: p for p in store.get_open_positions()}
            self.assertEqual(open_db["501"].volume, Decimal("0.07"))
            lc_501 = store.get_position_lifecycle("501")
            assert lc_501 is not None
            self.assertTrue(lc_501["partial_tp_done"])
            self.assertEqual(lc_501["tp_extensions"], 1)

    def test_live_close_position_partial_fill_syncs_remaining_volume_and_sync_prunes_stale_attempts(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            quote = Quote(
                symbol="XAUUSDc",
                time_msc=1_717_236_050_000,
                bid=Decimal("2504.00"),
                ask=Decimal("2504.20"),
                cursor="1",
            )
            svc, store, _md = self._make_live_service(Path(td), quote)
            pos = PaperPosition(
                position_id="601",
                symbol="XAUUSDc",
                side="buy",
                volume=Decimal("0.10"),
                entry_price=Decimal("2500.00"),
                stop_loss=Decimal("2500.60"),
                take_profit=Decimal("2512.00"),
                opened_at_msc=1_717_236_000_000,
                margin_used=Decimal("0"),
            )
            store.upsert_live_position(pos, origin="auto_x1")
            meta = svc._hydrate_tracked_meta(601, "buy", pos.entry_price, pos.stop_loss, "auto_x1", pos)
            self.assertTrue(meta["be_done"])

            mt5_pos = SimpleNamespace(
                ticket=601,
                symbol="XAUUSDc",
                type=0,
                volume=0.10,
                price_open=2500.00,
                price_current=2504.00,
                sl=2500.60,
                tp=2512.00,
                magic=svc.magic,
                comment="SMC_auto_x1",
                time_msc=1_717_236_000_000,
            )
            fake_mt5 = SimpleNamespace(
                ORDER_TYPE_BUY=0,
                ORDER_TYPE_SELL=1,
                TRADE_ACTION_DEAL=1,
                ORDER_TIME_GTC=0,
                ORDER_FILLING_IOC=1,
                TRADE_RETCODE_DONE=10009,
                TRADE_RETCODE_DONE_PARTIAL=10010,
                positions_get=MagicMock(return_value=[mt5_pos]),
                order_send=MagicMock(return_value=SimpleNamespace(retcode=10010, volume=0.04, comment="Partial")),
                symbol_info=MagicMock(return_value=SimpleNamespace(filling_mode=2, trade_tick_size=0.01)),
            )
            with patch("app.live_trading.mt5", fake_mt5):
                with self.assertRaises(PaperTradingError):
                    svc.close_position("601")

            rem_db = {p.position_id: p for p in store.get_open_positions()}["601"]
            self.assertEqual(rem_db.volume, Decimal("0.06"))

            svc._be_attempts[99999] = 12345
            svc._tp_ext_attempts[99999] = 12345
            svc._sltp_guard_attempts[99999] = 12345
            svc._tracked_positions[99999] = {"position": pos}
            with patch("app.live_trading.mt5", fake_mt5):
                svc.sync_positions_with_mt5()
            self.assertNotIn(99999, svc._be_attempts)
            self.assertNotIn(99999, svc._tp_ext_attempts)
            self.assertNotIn(99999, svc._sltp_guard_attempts)
            self.assertNotIn(99999, svc._tracked_positions)

    def test_paper_partial_close_scales_in_memory_margin_and_retries_hydration_after_transient_db_error(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            tmp_dir = Path(td)
            q_open = Quote(
                symbol="XAUUSDc",
                time_msc=1_717_236_000_000,
                bid=Decimal("2500.00"),
                ask=Decimal("2500.20"),
                cursor="1",
            )
            md = _FakeMarketData(q_open)
            db_path = tmp_dir / "paper.sqlite3"
            store = PaperStore(db_path)
            store.initialize(initial_balance=Decimal("1000"), leverage=200)
            md.settings = Settings(
                _env_file=None,
                paper_db_path=str(db_path),
                ohlcv_dir=str(tmp_dir / "ohlcv"),
            )
            svc = PaperTradingService(store, md, isolated_paper_label="X1")
            svc.recovery_complete = True
            pos = svc.open_position(
                "XAUUSDc",
                "buy",
                Decimal("0.10"),
                Decimal("2495.00"),
                Decimal("2510.20"),
                origin="auto_x1",
            )
            orig_margin = pos.margin_used
            self.assertGreater(orig_margin, Decimal("0"))

            svc_restarted = PaperTradingService(store, md, isolated_paper_label="X1")
            svc_restarted.recovery_complete = True
            store.save_position_lifecycle(pos.position_id, initial_risk=Decimal("5.20"), tp_extensions=0)

            with patch.object(store, "get_position_lifecycle", side_effect=RuntimeError("db busy")):
                svc_restarted._hydrate_paper_lifecycle(pos.position_id)
            self.assertNotIn(pos.position_id, svc_restarted._lifecycle_hydrated)

            svc_restarted._hydrate_paper_lifecycle(pos.position_id)
            self.assertIn(pos.position_id, svc_restarted._lifecycle_hydrated)
            self.assertEqual(svc_restarted._paper_initial_risks[pos.position_id], Decimal("5.20"))

            forced_decision = NearTpDecision(
                action=ACTION_EXTEND,
                new_sl=Decimal("2502.00"),
                new_tp=Decimal("2515.00"),
                note="ext",
                partial_volume=Decimal("0.05"),
                remaining_volume=Decimal("0.05"),
                post_partial_sl=Decimal("2503.00"),
                post_partial_tp=Decimal("2516.00"),
                post_partial_note="post_part_ext",
            )
            captured_notified: list[PaperPosition] = []
            q_near_tp = Quote(
                symbol="XAUUSDc",
                time_msc=1_717_236_060_000,
                bid=Decimal("2509.60"),
                ask=Decimal("2509.80"),
                cursor="2",
            )
            md.set_quote(q_near_tp)
            with (
                patch("app.lifecycle_contract.decide_near_tp_action", return_value=forced_decision),
                patch(
                    "app.notifier.notify_tp_extended",
                    side_effect=lambda _s, p, *a, **kw: captured_notified.append(p),
                ),
            ):
                svc_restarted.process_tick(q_near_tp)

            self.assertEqual(len(captured_notified), 1)
            db_pos = store.get_open_positions()[0]
            self.assertEqual(captured_notified[0].volume, Decimal("0.05"))
            self.assertEqual(captured_notified[0].margin_used, db_pos.margin_used)
            self.assertAlmostEqual(float(captured_notified[0].margin_used), float(orig_margin) * 0.5, places=6)


class BetaWaveCalendarPlanAndBridgeTests(unittest.TestCase):
    def test_econ_calendar_slot_sig_normalizes_timezone_offsets_and_offline_prunes_expired(self) -> None:
        w_utc = {
            "currencies": ["USD"],
            "start_utc": "2026-12-28T13:15:00+00:00",
            "end_utc": "2026-12-28T14:00:00+00:00",
        }
        w_hcm = {
            "currencies": ["USD"],
            "start_utc": "2026-12-28T20:15:00+07:00",
            "end_utc": "2026-12-28T21:00:00+07:00",
        }
        self.assertEqual(econ_calendar._window_slot_sig(w_utc), econ_calendar._window_slot_sig(w_hcm))

        with tempfile.TemporaryDirectory() as td:
            cal_dir = Path(td)
            now_ref = datetime(2026, 12, 28, 12, 0, 5, tzinfo=timezone.utc)
            (cal_dir / "today_events.json").write_text(
                json.dumps(
                    {
                        "macro_summary": "Manual macro summary",
                        "news_blackout_windows": [
                            {
                                "title": "Manual Pin FOMC",
                                "currencies": ["USD"],
                                "start_utc": (now_ref + timedelta(hours=2)).isoformat(),
                                "end_utc": (now_ref + timedelta(hours=3)).isoformat(),
                                "source": "manual_user_pin",
                                "manual": True,
                            },
                            {
                                "title": "Unexpired Auto CPI",
                                "currencies": ["USD"],
                                "start_utc": (now_ref + timedelta(hours=4)).isoformat(),
                                "end_utc": (now_ref + timedelta(hours=5)).isoformat(),
                                "source": "auto_economic_calendar",
                            },
                            {
                                "title": "Expired Old Event",
                                "currencies": ["USD"],
                                "start_utc": (now_ref - timedelta(hours=3)).isoformat(),
                                "end_utc": (now_ref - timedelta(hours=2)).isoformat(),
                                "source": "auto_economic_calendar",
                            },
                        ],
                        "thin_liquidity_windows": [],
                    }
                ),
                encoding="utf-8",
            )
            with patch("app.econ_calendar.urllib.request.urlopen", side_effect=OSError("offline")):
                res = econ_calendar.fetch_and_update_events(cal_dir, cache_ttl_minutes=0, now_utc=now_ref)

            self.assertTrue(res["ok"])
            self.assertEqual(res["source"], "offline_existing")
            titles = [w["title"] for w in res["news_blackout_windows"]]
            self.assertIn("Manual Pin FOMC", titles)
            self.assertIn("Unexpired Auto CPI", titles)
            self.assertNotIn("Expired Old Event", titles)

    def test_rebuild_plan_sync_preserves_manual_pins_and_unexpired_windows_when_calendar_offline_empty(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            tmp_dir = Path(td)
            map_path = tmp_dir / "daily_liquidity_map.json"
            now_ref = datetime(2026, 12, 28, 13, 0, 5, tzinfo=timezone.utc)
            existing_map = {
                "schema_version": 1,
                "generated_at": (now_ref - timedelta(hours=1)).isoformat(),
                "macro_summary": "Existing macro shield",
                "news_blackout_windows": [
                    {
                        "title": "Manual Pin Shield",
                        "currencies": ["USD"],
                        "start_utc": (now_ref + timedelta(hours=1)).isoformat(),
                        "end_utc": (now_ref + timedelta(hours=2)).isoformat(),
                        "manual": True,
                        "enabled": True,
                        "source": "manual_user_pin",
                    },
                    {
                        "title": "Unexpired Auto NFP",
                        "currencies": ["USD"],
                        "start_utc": (now_ref + timedelta(hours=3)).isoformat(),
                        "end_utc": (now_ref + timedelta(hours=4)).isoformat(),
                        "source": "auto_economic_calendar",
                    },
                ],
                "thin_liquidity_windows": [],
                "symbols": {
                    "XAUUSDc": {
                        "symbol": "XAUUSDc",
                        "key_levels": [
                            {
                                "id": "pin1",
                                "kind": "custom_key",
                                "side": "sell",
                                "price": 2555.0,
                                "source_tf": "manual",
                                "base_score": 4.2,
                                "manual": True,
                                "enabled": True,
                            }
                        ],
                        "avoid_zones": [],
                    }
                },
            }
            map_path.write_text(json.dumps(existing_map), encoding="utf-8")
            ohlcv_dir = tmp_dir / "ohlcv"
            ohlcv_dir.mkdir(parents=True, exist_ok=True)

            offline_empty = {
                "ok": False,
                "source": "offline_empty",
                "macro_summary": "Chế độ Offline",
                "news_blackout_windows": [],
                "thin_liquidity_windows": [],
            }
            fake_settings = Settings(
                telegram_bot_token="",
                telegram_chat_id="",
                ohlcv_dir=str(ohlcv_dir),
            )
            try:
                with (
                    patch.object(liquidity_context, "DEFAULT_MAP_PATH", map_path),
                    patch.object(plan_api, "get_settings", return_value=fake_settings),
                    patch("app.econ_calendar.fetch_and_update_events", return_value=offline_empty),
                    patch("scripts.build_daily_liquidity_map.extract_symbol_map", side_effect=lambda s, f, as_of_utc=None: {"symbol": s, "key_levels": [], "avoid_zones": []}),
                ):
                    liquidity_context.load_liquidity_map(force=True)
                    rebuilt = plan_api.rebuild_all_symbols_plan_sync(
                        None,
                        notify_source=None,
                        as_of_utc=now_ref,
                        refresh_calendar=True,
                    )
            finally:
                liquidity_context.load_liquidity_map(force=True)

            titles = [w["title"] for w in rebuilt["news_blackout_windows"]]
            self.assertIn("Manual Pin Shield", titles)
            self.assertIn("Unexpired Auto NFP", titles)
            xau_levels = rebuilt["symbols"]["XAUUSDc"]["key_levels"]
            self.assertTrue(any(kl.get("id") == "pin1" and kl.get("manual") for kl in xau_levels))

    def test_bridge_push_liquidity_map_archives_snapshot(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            map_path = Path(td) / "daily_liquidity_map.json"
            map_path.write_text(json.dumps({"schema_version": 1, "symbols": {}}), encoding="utf-8")
            req_payload = bridge_api.LiquidityMapPushRequest(
                schema_version=1,
                macro_summary="Bridge Push Test",
                symbols={"XAUUSDc": {"key_levels": [{"kind": "pdh", "side": "sell", "price": 2520.0}]}},
            )
            fake_req = SimpleNamespace(
                headers={},
                client=SimpleNamespace(host="127.0.0.1"),
            )
            try:
                with (
                    patch.object(liquidity_context, "DEFAULT_MAP_PATH", map_path),
                    patch.object(bridge_api, "verify_bridge_access", return_value=None),
                    patch("app.map_plan_archive.append_map_plan_snapshot") as mock_archive,
                ):
                    liquidity_context.load_liquidity_map(force=True)
                    resp = bridge_api.bridge_push_liquidity_map(req_payload, fake_req)
            finally:
                liquidity_context.load_liquidity_map(force=True)

            self.assertTrue(resp["ok"])
            self.assertEqual(resp["total_key_levels"], 1)
            mock_archive.assert_called_once()
            self.assertEqual(mock_archive.call_args.kwargs["source"], "bridge_push")

    def test_bridge_update_smc_params_syncs_all_l2_rr_and_penetration_keys_to_exp_runner(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            data_dir = root / "data"
            data_dir.mkdir(parents=True, exist_ok=True)
            store = PaperStore(data_dir / "paper_trading.sqlite3")
            store.initialize(initial_balance=Decimal("1000"), leverage=200)

            fake_app_state = SimpleNamespace(
                paper_store=store,
                root_dir=root,
                smc_auto_engine=None,
            )
            fake_req = SimpleNamespace(
                headers={},
                client=SimpleNamespace(host="127.0.0.1"),
                app=SimpleNamespace(state=fake_app_state),
            )
            payload = bridge_api.BridgeParamUpdateRequest(
                symbol="XAUUSDc",
                l2_min_penetration_atr=0.04,
                l2_min_opposing_rr=1.45,
                l2_max_opposing_rr=2.35,
                log_cooldown=False,
            )
            synced_calls: list[tuple[str | None, int, dict]] = []

            with (
                patch.object(bridge_api, "verify_bridge_access", return_value=None),
                patch("tools.agent_bus.find_blocking_locks", return_value=[]),
                patch(
                    "app.paper_api._sync_exp_runner_for_core_slot",
                    side_effect=lambda _req, sym, slot, upd: synced_calls.append((sym, slot, dict(upd))),
                ),
            ):
                res = bridge_api.bridge_update_smc_params(payload, fake_req)

            self.assertTrue(res["ok"])
            self.assertEqual(len(synced_calls), 1)
            sym_called, slot_called, upd_called = synced_calls[0]
            self.assertEqual(sym_called, "XAUUSDc")
            self.assertEqual(slot_called, 2)
            self.assertEqual(upd_called["min_penetration_atr"], 0.04)
            self.assertEqual(upd_called["min_opposing_rr"], 1.45)
            self.assertEqual(upd_called["max_opposing_rr"], 2.35)

    def test_remote_pin_login_html_escapes_untrusted_error_message(self) -> None:
        from app.main import _render_remote_pin_login_html

        raw_err = '<script>alert("xss")</script>&"quote"'
        rendered = _render_remote_pin_login_html(raw_err)
        self.assertNotIn("<script>", rendered)
        self.assertIn("&lt;script&gt;alert(&quot;xss&quot;)&lt;/script&gt;&amp;&quot;quote&quot;", rendered)


if __name__ == "__main__":
    unittest.main()

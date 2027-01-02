from __future__ import annotations

from decimal import Decimal
import json
from pathlib import Path
import subprocess
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import MagicMock, patch

from fastapi.testclient import TestClient
import pandas as pd

from app.boss_flow import BossFlowManager
from app.config import Settings
from app.notifier import format_position_closed_message
from app.paper_api import PaperTradingService, export_trade_history_md
from app.paper_store import PaperStore
from app.paper_trading import PaperPosition, Quote, SymbolSpec
from app.position_close_review import (
    build_position_close_review_payload,
    extract_close_reason_summary,
    pre_llm_close_payload_failures,
    run_position_close_review_with_agy,
    should_execute_position_close,
)
from app.trading_report import build_symbol_trading_report
from app.tuning_journal import read_events


def _make_ohlcv_df(start_iso: str, periods: int, freq: str, base_price: float = 2500.0) -> pd.DataFrame:
    times = pd.date_range(start_iso, periods=periods, freq=freq, tz="UTC")
    rows = []
    for i, ts in enumerate(times):
        o = base_price + (i % 6) * 0.6
        h = o + 1.5
        lo = o - 1.4
        c = o + (0.5 if i % 2 == 0 else -0.4)
        rows.append(
            {
                "datetime": ts,
                "open": o,
                "high": h,
                "low": lo,
                "close": c,
                "tick_volume": 120 + i,
            }
        )
    return pd.DataFrame(rows)


def _xau_spec() -> SymbolSpec:
    return SymbolSpec(
        symbol="XAUUSDc",
        digits=2,
        tick_size=Decimal("0.01"),
        volume_min=Decimal("0.01"),
        volume_max=Decimal("100"),
        volume_step=Decimal("0.01"),
        contract_size=Decimal("100"),
        currency_base="XAU",
        currency_profit="USD",
        currency_margin="USD",
        trade_calc_mode=2,
    )


class _FakeMarketData:
    def __init__(self, quote: Quote, frames: dict[str, pd.DataFrame]) -> None:
        self.connected = True
        self._quote = quote
        self._frames = frames
        self.settings = SimpleNamespace(symbol="XAUUSDc", ohlcv_dir="")

    def get_symbols(self) -> list[SymbolSpec]:
        return [_xau_spec()]

    def get_latest_quote(self, symbol: str) -> Quote | None:
        if symbol.casefold() == self._quote.symbol.casefold():
            return self._quote
        return None

    def get_quote_age_seconds(self, symbol: str) -> float:
        return 0.2

    def set_watchlist(self, symbols: set[str]) -> None:
        return None

    def get_closed_frames(self, symbol: str) -> dict[str, pd.DataFrame]:
        if symbol.casefold() == self._quote.symbol.casefold():
            return dict(self._frames)
        return {}


class PositionCloseReviewTests(unittest.TestCase):
    def setUp(self) -> None:
        self._tg_patcher = patch("app.notifier.dispatch_telegram_notify")
        self._tg_patcher.start()

    def tearDown(self) -> None:
        self._tg_patcher.stop()

    def test_build_payload_no_lookahead_and_buy_sell_excursion_symmetry(self) -> None:
        as_of = pd.Timestamp("2026-06-01T10:30:00Z")
        opened_at = pd.Timestamp("2026-06-01T09:30:00Z")
        htf_df = _make_ohlcv_df("2026-05-24T00:00:00Z", 60, "4h", 2500.0)
        mtf_df = _make_ohlcv_df("2026-05-29T00:00:00Z", 85, "1h", 2500.0)
        ltf_df = _make_ohlcv_df("2026-06-01T05:00:00Z", 80, "5min", 2500.0)

        closed_post_entry = ltf_df[
            (ltf_df["datetime"] + pd.Timedelta(minutes=5) > opened_at)
            & (ltf_df["datetime"] + pd.Timedelta(minutes=5) <= as_of)
        ]
        peak_bar_idx = closed_post_entry.index[4]
        trough_bar_idx = closed_post_entry.index[2]
        ltf_df.loc[peak_bar_idx, "high"] = 2510.0
        ltf_df.loc[trough_bar_idx, "low"] = 2496.0

        future_bars = ltf_df[ltf_df["datetime"] + pd.Timedelta(minutes=5) > as_of]
        self.assertGreater(len(future_bars), 0)
        ltf_df.loc[future_bars.index[0], "high"] = 2999.0
        ltf_df.loc[future_bars.index[0], "low"] = 1999.0

        buy_payload = build_position_close_review_payload(
            review_id="CLOSE:X1:p1",
            mode="paper",
            as_of=as_of,
            symbol="XAUUSDc",
            bid=2504.0,
            ask=2504.4,
            position_id="p1",
            side="buy",
            volume=0.05,
            entry_price=2500.0,
            stop_loss=2500.0,
            take_profit=2512.0,
            opened_at=opened_at,
            flow_id="X1",
            origin="auto_x1",
            strategy_kind="smc_poi_stack",
            unrealized_pnl=20.0,
            initial_risk_points=4.0,
            lifecycle_state={"partial_tp_done": True, "tp_extensions": 1, "defensive_locked": False},
            htf_tf="4h",
            mtf_tf="1h",
            ltf_tf="5m",
            htf_df=htf_df,
            mtf_df=mtf_df,
            ltf_df=ltf_df,
        )

        for slot in ("htf", "mtf", "ltf"):
            candles = buy_payload["timeframes"][slot]["candles"]
            self.assertGreater(len(candles), 0)
            for c in candles:
                self.assertLessEqual(pd.Timestamp(c[0]), as_of)

        b_ctx = buy_payload["position_context"]
        self.assertEqual(buy_payload["current_price"]["executable_exit_price"], 2504.0)
        self.assertTrue(b_ctx["sl_is_at_be_or_profit"])
        self.assertEqual(b_ctx["initial_risk_points"], 4.0)
        self.assertAlmostEqual(b_ctx["current_r"], 1.0, places=3)
        self.assertTrue(b_ctx["lifecycle_state"]["partial_tp_done"])
        self.assertEqual(b_ctx["post_entry_excursion"]["mfe_price"], 2510.0)
        self.assertAlmostEqual(b_ctx["post_entry_excursion"]["mfe_r"], 2.5, places=3)
        self.assertEqual(b_ctx["post_entry_excursion"]["mae_price"], 2496.0)
        self.assertAlmostEqual(b_ctx["post_entry_excursion"]["mae_r"], -1.0, places=3)
        self.assertAlmostEqual(b_ctx["post_entry_excursion"]["giveback_from_peak_r"], 1.5, places=3)

        sell_payload = build_position_close_review_payload(
            review_id="CLOSE:X5:p2",
            mode="live",
            as_of=as_of,
            symbol="XAUUSDc",
            bid=2501.6,
            ask=2502.0,
            position_id="p2",
            side="sell",
            volume=0.05,
            entry_price=2506.0,
            stop_loss=2510.0,
            take_profit=2494.0,
            opened_at=opened_at,
            flow_id="X5",
            origin="auto_x5",
            htf_tf="4h",
            mtf_tf="1h",
            ltf_tf="5m",
            htf_df=htf_df,
            mtf_df=mtf_df,
            ltf_df=ltf_df,
        )
        s_ctx = sell_payload["position_context"]
        self.assertEqual(sell_payload["current_price"]["executable_exit_price"], 2502.0)
        self.assertFalse(s_ctx["sl_is_at_be_or_profit"])
        self.assertAlmostEqual(s_ctx["current_r"], 1.0, places=3)
        self.assertEqual(s_ctx["post_entry_excursion"]["mfe_price"], 2496.0)
        self.assertAlmostEqual(s_ctx["post_entry_excursion"]["mfe_r"], 2.5, places=3)
        self.assertEqual(s_ctx["post_entry_excursion"]["mae_price"], 2510.0)
        self.assertAlmostEqual(s_ctx["post_entry_excursion"]["mae_r"], -1.0, places=3)
        self.assertAlmostEqual(s_ctx["post_entry_excursion"]["giveback_from_peak_r"], 1.5, places=3)

        no_sl_sell = build_position_close_review_payload(
            review_id="CLOSE:M:p3",
            mode="live",
            as_of=as_of,
            symbol="XAUUSDc",
            bid=2501.6,
            ask=2502.0,
            position_id="p3",
            side="sell",
            volume=0.05,
            entry_price=2506.0,
            stop_loss=0.0,
            take_profit=0.0,
            opened_at=opened_at,
            htf_df=htf_df,
            mtf_df=mtf_df,
            ltf_df=ltf_df,
        )
        self.assertFalse(no_sl_sell["position_context"]["sl_is_at_be_or_profit"])

    def test_should_execute_and_pre_llm_gates_and_cli_runner(self) -> None:
        self.assertEqual(
            should_execute_position_close(
                {
                    "decision": "CLOSE_NOW",
                    "close_confidence_score": 78,
                    "gate_failures": [],
                    "lookahead_check": {"future_data_found": False},
                },
                min_close_score=70,
            ),
            (True, "ok"),
        )
        self.assertFalse(
            should_execute_position_close(
                {"decision": "HOLD_POSITION", "close_confidence_score": 85},
                min_close_score=70,
            )[0]
        )
        self.assertFalse(
            should_execute_position_close(
                {"decision": "CLOSE_NOW", "close_confidence_score": 65},
                min_close_score=70,
            )[0]
        )
        self.assertFalse(
            should_execute_position_close(
                {
                    "decision": "CLOSE_NOW",
                    "close_confidence_score": 88,
                    "gate_failures": ["LOOKAHEAD_DETECTED"],
                },
                min_close_score=70,
            )[0]
        )
        self.assertFalse(
            should_execute_position_close(
                {
                    "decision": "CLOSE_NOW",
                    "close_confidence_score": 88,
                    "lookahead_check": {"future_data_found": True},
                },
                min_close_score=70,
            )[0]
        )

        bad_failures = pre_llm_close_payload_failures(
            {"position_context": {"position_id": "", "entry_price": 0}, "current_price": {"bid": 10, "ask": 9}}
        )
        self.assertIn("MISSING_POSITION_CONTEXT", bad_failures)
        self.assertIn("INVALID_CURRENT_PRICE", bad_failures)
        self.assertIn("MISSING_TIMEFRAMES", bad_failures)

        note, code, score = extract_close_reason_summary(
            {
                "close_reason_code": "STRUCTURE_INVALIDATED",
                "close_confidence_score": 84,
                "close_reason": "Đóng thân nến M5 phá đáy OB hỗ trợ 2498.0.",
            }
        )
        self.assertEqual(code, "STRUCTURE_INVALIDATED")
        self.assertEqual(score, 84.0)
        self.assertIn("2498.0", note)

        with tempfile.TemporaryDirectory() as tmp:
            prompt_p = Path(tmp) / "AI_Position_Close_Review.md"
            prompt_p.write_text("# Close Prompt Marker", encoding="utf-8")
            stream_out = (
                json.dumps(
                    {
                        "event": "result",
                        "result": {
                            "status": "OK",
                            "response": '```json\n{"decision": "CLOSE_NOW", "close_confidence_score": 81, "close_reason_code": "PROFIT_PROTECTION", "close_reason": "Trả lại 0.9R từ đỉnh."}\n```',
                        },
                    },
                    ensure_ascii=False,
                )
                + "\n"
            )
            fake_proc = subprocess.CompletedProcess(args=["agy"], returncode=0, stdout=stream_out, stderr="")
            with patch("shutil.which", return_value="C:/bin/agy.cmd"), patch("subprocess.run", return_value=fake_proc) as run_mock:
                parsed = run_position_close_review_with_agy(
                    {"review_id": "r1"},
                    prompt_path=prompt_p,
                    model="gemini-4-carbon",
                    effort="medium",
                    timeout_seconds=90,
                )
            self.assertEqual(parsed["decision"], "CLOSE_NOW")
            self.assertEqual(parsed["close_confidence_score"], 81)
            called_cmd = run_mock.call_args.args[0]
            self.assertIn("--model", called_cmd)
            self.assertIn("gemini-4-carbon", called_cmd)
            self.assertIn("--effort", called_cmd)

    def test_paper_store_close_notes_history_markdown_notifier_and_trading_report(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            db_path = tmp_path / "paper_trading.sqlite3"
            store = PaperStore(db_path)
            store.initialize(initial_balance=Decimal("1000"), leverage=500)

            quote_open = Quote(
                symbol="XAUUSDc",
                time_msc=1_717_236_000_000,
                bid=Decimal("2500.00"),
                ask=Decimal("2500.30"),
                cursor="1717236000000:1",
            )
            quote_close = Quote(
                symbol="XAUUSDc",
                time_msc=1_717_239_600_000,
                bid=Decimal("2504.30"),
                ask=Decimal("2504.60"),
                cursor="1717239600000:2",
            )
            md = _FakeMarketData(quote_open, {})
            svc = PaperTradingService(store, md)
            svc.recovery_complete = True

            pos = svc.open_position(
                "XAUUSDc",
                "buy",
                Decimal("0.05"),
                Decimal("2495.00"),
                Decimal("2512.00"),
                origin="auto_x1",
            )
            md._quote = quote_close

            close_meta = {
                "close_source": "agy_ai",
                "close_reason_code": "OPPOSING_SWEEP_REJECTION",
                "close_note": "Chạm OB 1H [2504.5-2506.0] xuất hiện sweep_reject và gãy CHoCH 1m.",
                "ai_score": 83.0,
                "review_id": "CLOSE:X1:test",
                "model": "gemini-4-carbon",
            }
            with patch("app.paper_api.DEFAULT_REPORTS_DIR", tmp_path / "reports"):
                trade = svc.close_position(
                    pos.position_id,
                    close_note=close_meta["close_note"],
                    close_meta=close_meta,
                )
            self.assertEqual(trade.reason, "manual")

            stored_note = store.get_close_note(pos.position_id)
            self.assertIsNotNone(stored_note)
            assert stored_note is not None
            self.assertEqual(stored_note["close_source"], "agy_ai")
            self.assertEqual(stored_note["close_reason_code"], "OPPOSING_SWEEP_REJECTION")
            self.assertEqual(stored_note["ai_score"], 83.0)
            self.assertIn("sweep_reject", stored_note["close_note"])

            hist_rows = svc.history(limit=10)
            self.assertEqual(len(hist_rows), 1)
            self.assertEqual(hist_rows[0]["close_source"], "agy_ai")
            self.assertEqual(hist_rows[0]["ai_close_score"], 83.0)
            self.assertIn("CHoCH 1m", hist_rows[0]["close_note"])

            md_file = export_trade_history_md(store, reports_dir=tmp_path / "reports")
            md_text = Path(md_file).read_text(encoding="utf-8")
            self.assertIn("🤖 AGY:", md_text)
            self.assertIn("sweep_reject", md_text)

            tg_msg = format_position_closed_message(
                trade,
                origin="auto_x1",
                close_note=close_meta["close_note"],
                close_source="agy_ai",
            )
            self.assertIn("Đóng theo đánh giá AI (agy)", tg_msg)
            self.assertIn("Chi tiết lý do:", tg_msg)
            self.assertIn("sweep_reject", tg_msg)

            rpt = build_symbol_trading_report("XAUUSDc", period="all", data_dir=tmp_path)
            self.assertEqual(len(rpt["recent_trades"]), 1)
            self.assertEqual(rpt["recent_trades"][0]["close_source"], "agy_ai")
            self.assertEqual(rpt["recent_trades"][0]["close_reason_code"], "OPPOSING_SWEEP_REJECTION")
            self.assertIn("sweep_reject", rpt["recent_trades"][0]["close_note"])

    def test_boss_manager_auto_closes_and_journals_across_flows_and_confirmation_mode(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            tmp_dir = Path(tmp)
            as_of_msc = int(pd.Timestamp("2026-06-01T10:30:00Z").timestamp() * 1000)
            quote = Quote(
                symbol="XAUUSDc",
                time_msc=as_of_msc,
                bid=Decimal("2503.00"),
                ask=Decimal("2503.30"),
                cursor=f"{as_of_msc}:1",
            )
            frames = {
                "4h": _make_ohlcv_df("2026-05-20T00:00:00Z", 65, "4h", 2500.0),
                "1h": _make_ohlcv_df("2026-05-28T00:00:00Z", 95, "1h", 2500.0),
                "15min": _make_ohlcv_df("2026-05-31T12:00:00Z", 90, "15min", 2500.0),
                "5min": _make_ohlcv_df("2026-06-01T04:00:00Z", 78, "5min", 2500.0),
            }
            md = _FakeMarketData(quote, frames)

            x1_store = PaperStore(tmp_dir / "x1_paper.sqlite3")
            x1_store.initialize(initial_balance=Decimal("500"), leverage=500)
            x1_svc = PaperTradingService(x1_store, md, isolated_paper_label="X1")
            x1_svc.recovery_complete = True
            p_x1 = x1_svc.open_position(
                "XAUUSDc",
                "buy",
                Decimal("0.02"),
                Decimal("2496.00"),
                Decimal("2512.00"),
                origin="auto_x1",
            )

            x5_store = PaperStore(tmp_dir / "x5_paper.sqlite3")
            x5_store.initialize(initial_balance=Decimal("500"), leverage=500)
            x5_svc = PaperTradingService(x5_store, md, isolated_paper_label="X5")
            x5_svc.recovery_complete = True
            p_x5 = x5_svc.open_position(
                "XAUUSDc",
                "sell",
                Decimal("0.02"),
                Decimal("2510.00"),
                Decimal("2492.00"),
                origin="auto_x5",
            )

            fake_runners = {
                "X1": SimpleNamespace(
                    config=SimpleNamespace(
                        flow_id="X1",
                        symbol="XAUUSDc",
                        live_mode=False,
                        trigger_tf="15min",
                        setup_tf="1h",
                        macro_tf="4h",
                        poi_kind="smc_poi_stack",
                    ),
                    store=x1_store,
                    service=x1_svc,
                    _latest_closed_frames=frames,
                ),
                "X5": SimpleNamespace(
                    config=SimpleNamespace(
                        flow_id="X5",
                        symbol="XAUUSDc",
                        live_mode=False,
                        trigger_tf="5min",
                        setup_tf="15min",
                        macro_tf="1h",
                        poi_kind="sfp_sweep",
                    ),
                    store=x5_store,
                    service=x5_svc,
                    _latest_closed_frames=frames,
                ),
            }

            journal_file = tmp_dir / "live_journal.jsonl"

            def _exp_close(flow_id: str, position_id: str, *, close_note: str | None = None, close_meta: dict | None = None):
                r = fake_runners[flow_id.upper()]
                return r.service.close_position(position_id, close_note=close_note, close_meta=close_meta)

            fake_exp_mgr = SimpleNamespace(
                runners=fake_runners,
                journal_path=journal_file,
                close_position=_exp_close,
            )

            def _fake_close_agy(payload: dict, **_kwargs):
                fid = payload["position_context"]["flow_id"]
                if fid == "X1":
                    return {
                        "review_id": payload["review_id"],
                        "position_id": payload["position_context"]["position_id"],
                        "decision": "CLOSE_NOW",
                        "close_urgency": "IMMEDIATE",
                        "close_reason_code": "STRUCTURE_INVALIDATED",
                        "close_confidence_score": 86,
                        "close_reason": "Nến 15m đóng gãy cấu trúc tăng và phá đáy vùng cầu đỡ lệnh.",
                        "hold_reason": "",
                        "gate_failures": [],
                        "lookahead_check": {"future_data_found": False},
                    }
                return {
                    "review_id": payload["review_id"],
                    "position_id": payload["position_context"]["position_id"],
                    "decision": "HOLD_POSITION",
                    "close_urgency": "LOW",
                    "close_reason_code": "THESIS_INTACT",
                    "close_confidence_score": 32,
                    "close_reason": "",
                    "hold_reason": "Cấu trúc giảm trên 15m vẫn nguyên vẹn, chưa chạm cản ngược chiều.",
                    "gate_failures": [],
                    "lookahead_check": {"future_data_found": False},
                }

            prompt_file = tmp_dir / "AI_Position_Close_Review.md"
            prompt_file.write_text("# Close Review Prompt", encoding="utf-8")

            boss = BossFlowManager(
                settings=Settings(telegram_bot_token="", telegram_chat_id=""),
                market_data=md,
                data_dir=tmp_dir,
                close_prompt_path=prompt_file,
                close_runner=_fake_close_agy,
            )
            boss.bind_runtime_sources(experimental_flows=fake_exp_mgr)
            boss.update_config(enabled=False, auto_execute_closes=True, min_close_score=70)

            open_before = boss.list_system_open_positions()
            self.assertEqual(len(open_before), 2)

            batch_res = boss.evaluate_all_open_positions_close(sync=True)
            self.assertEqual(batch_res["total_open_matched"], 2)

            self.assertEqual(len(x1_store.get_open_positions()), 0)
            self.assertEqual(len(x5_store.get_open_positions()), 1)

            x1_note = x1_store.get_close_note(p_x1.position_id)
            self.assertIsNotNone(x1_note)
            assert x1_note is not None
            self.assertEqual(x1_note["close_source"], "agy_ai")
            self.assertEqual(x1_note["close_reason_code"], "STRUCTURE_INVALIDATED")
            self.assertIn("gãy cấu trúc tăng", x1_note["close_note"])

            j_events = read_events(journal_file)
            self.assertEqual(len(j_events), 1)
            self.assertEqual(j_events[0]["event"], "agy_close")
            self.assertEqual(j_events[0]["flow"], "X1")
            self.assertEqual(j_events[0]["position_id"], p_x1.position_id)
            self.assertIn("gãy cấu trúc tăng", j_events[0]["close_reason"])

            close_reviews = boss.recent_close_reviews(limit=10)
            self.assertEqual(len(close_reviews), 2)

            def _always_close_agy(payload: dict, **_kwargs):
                return {
                    "review_id": payload["review_id"],
                    "position_id": payload["position_context"]["position_id"],
                    "decision": "CLOSE_NOW",
                    "close_urgency": "HIGH",
                    "close_reason_code": "MACRO_EVENT_RISK",
                    "close_confidence_score": 79,
                    "close_reason": "Sát giờ công bố CPI Mỹ 15 phút trong khi vị thế chưa dời BE.",
                    "hold_reason": "",
                    "gate_failures": [],
                    "lookahead_check": {"future_data_found": False},
                }

            boss._close_runner = _always_close_agy
            boss.update_config(auto_execute_closes=False)

            rec_pending = boss.evaluate_position_close(
                position_id=p_x5.position_id,
                flow_id="X5",
                sync=True,
            )
            self.assertEqual(rec_pending["decision"], "CLOSE_NOW")
            self.assertFalse(rec_pending["execution"]["closed"])
            self.assertTrue(rec_pending["execution"]["pending_confirmation"])
            self.assertEqual(len(x5_store.get_open_positions()), 1)

            exec_confirm = boss.execute_close_from_review(rec_pending["review_id"])
            self.assertEqual(exec_confirm["status"], "ok")
            self.assertTrue(exec_confirm["execution"]["closed"])
            self.assertEqual(len(x5_store.get_open_positions()), 0)

            x5_note = x5_store.get_close_note(p_x5.position_id)
            self.assertIsNotNone(x5_note)
            assert x5_note is not None
            self.assertIn("CPI Mỹ", x5_note["close_note"])
            self.assertEqual(len(read_events(journal_file)), 2)

    def test_already_closed_before_worker_start_is_skipped_without_calling_agy(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            tmp_dir = Path(tmp)
            mock_runner = MagicMock()
            boss = BossFlowManager(
                data_dir=tmp_dir,
                close_runner=mock_runner,
            )
            res = boss.process_close_event(
                {
                    "job_kind": "close_review",
                    "review_id": "CLOSE:X1:gone",
                    "flow_id": "CLOSE(X1#gone)",
                    "origin_flow_id": "X1",
                    "position_id": "gone",
                    "symbol": "XAUUSDc",
                    "mode": "paper",
                }
            )
            self.assertEqual(res["status"], "skipped")
            self.assertEqual(res["decision"], "SKIPPED_ALREADY_CLOSED")
            mock_runner.assert_not_called()

    def test_fastapi_close_evaluation_endpoints(self) -> None:
        import app.main as main_mod

        with tempfile.TemporaryDirectory() as tmp:
            tmp_dir = Path(tmp)
            as_of_msc = int(pd.Timestamp("2026-06-01T10:30:00Z").timestamp() * 1000)
            quote = Quote(
                symbol="XAUUSDc",
                time_msc=as_of_msc,
                bid=Decimal("2502.00"),
                ask=Decimal("2502.30"),
                cursor=f"{as_of_msc}:1",
            )
            frames = {
                "4h": _make_ohlcv_df("2026-05-20T00:00:00Z", 65, "4h", 2500.0),
                "1h": _make_ohlcv_df("2026-05-28T00:00:00Z", 95, "1h", 2500.0),
                "15min": _make_ohlcv_df("2026-05-31T12:00:00Z", 90, "15min", 2500.0),
            }
            md = _FakeMarketData(quote, frames)
            prompt_file = tmp_dir / "AI_Position_Close_Review.md"
            prompt_file.write_text("# Close Review Prompt", encoding="utf-8")

            def _close_runner(payload: dict, **_kwargs):
                return {
                    "review_id": payload["review_id"],
                    "position_id": payload["position_context"]["position_id"],
                    "decision": "CLOSE_NOW",
                    "close_urgency": "IMMEDIATE",
                    "close_reason_code": "PROFIT_PROTECTION",
                    "close_confidence_score": 82,
                    "close_reason": "Khóa lợi nhuận do gặp kháng cự mạnh 1H.",
                    "hold_reason": "",
                    "gate_failures": [],
                    "lookahead_check": {"future_data_found": False},
                }

            boss = BossFlowManager(
                settings=Settings(telegram_bot_token="", telegram_chat_id=""),
                market_data=md,
                data_dir=tmp_dir,
                close_prompt_path=prompt_file,
                close_runner=_close_runner,
            )
            assert boss.service is not None
            boss.service.recovery_complete = True
            boss_pos = boss.service.open_position(
                "XAUUSDc",
                "buy",
                Decimal("0.03"),
                Decimal("2496.00"),
                Decimal("2510.00"),
                origin="flow_BOSS",
            )

            prev_boss = getattr(main_mod.app.state, "boss_flow", None)
            main_mod.app.state.boss_flow = boss
            try:
                client = TestClient(main_mod.app, raise_server_exceptions=True)

                cfg_resp = client.post(
                    "/api/boss/config",
                    json={"auto_execute_closes": False, "min_close_score": 72},
                )
                self.assertEqual(cfg_resp.status_code, 200)
                self.assertFalse(cfg_resp.json()["config"]["auto_execute_closes"])
                self.assertEqual(cfg_resp.json()["config"]["min_close_score"], 72)

                open_resp = client.get("/api/positions/open?flow_id=BOSS")
                self.assertEqual(open_resp.status_code, 200)
                self.assertEqual(open_resp.json()["count"], 1)

                eval_resp = client.post(
                    f"/api/boss/positions/{boss_pos.position_id}/evaluate-close",
                    json={"sync": True},
                )
                self.assertEqual(eval_resp.status_code, 200)
                ev_data = eval_resp.json()
                self.assertEqual(ev_data["decision"], "CLOSE_NOW")
                self.assertFalse(ev_data["execution"]["closed"])

                exec_resp = client.post(f"/api/boss/close-reviews/{ev_data['review_id']}/execute")
                self.assertEqual(exec_resp.status_code, 200)
                self.assertTrue(exec_resp.json()["execution"]["closed"])

                revs_resp = client.get("/api/boss/close-reviews")
                self.assertEqual(revs_resp.status_code, 200)
                self.assertGreaterEqual(revs_resp.json()["count"], 1)

                st_resp = client.get("/api/boss/status")
                self.assertEqual(st_resp.status_code, 200)
                hist_items = st_resp.json()["performance"]["recent_history"]
                self.assertEqual(len(hist_items), 1)
                self.assertEqual(hist_items[0]["close_source"], "agy_ai")
                self.assertIn("kháng cự mạnh 1H", hist_items[0]["close_note"])
            finally:
                boss.stop()
                main_mod.app.state.boss_flow = prev_boss

    def test_live_mt5_close_position_persists_agy_close_note_and_comment(self) -> None:
        from app.live_trading import LiveMT5TradingService

        with tempfile.TemporaryDirectory() as tmp:
            tmp_dir = Path(tmp)
            store = PaperStore(tmp_dir / "live.sqlite3")
            store.initialize(initial_balance=Decimal("1000"), leverage=500)
            pos = PaperPosition(
                position_id="998877",
                symbol="XAUUSDc",
                side="buy",
                volume=Decimal("0.05"),
                entry_price=Decimal("2500.00"),
                stop_loss=Decimal("2495.00"),
                take_profit=Decimal("2510.00"),
                opened_at_msc=1_717_236_000_000,
                margin_used=Decimal("25.00"),
            )
            store.upsert_live_position(pos, origin="auto_x1")

            quote = Quote(
                symbol="XAUUSDc",
                time_msc=1_717_239_600_000,
                bid=Decimal("2503.50"),
                ask=Decimal("2503.80"),
                cursor="1717239600000:1",
            )
            md = _FakeMarketData(quote, {})
            live_svc = LiveMT5TradingService(
                md,
                Settings(telegram_bot_token="", telegram_chat_id=""),
                store,
            )

            fake_mt5_pos = SimpleNamespace(
                ticket=998877,
                symbol="XAUUSDc",
                type=0,
                volume=0.05,
                price_open=2500.00,
                price_current=2503.50,
                sl=2495.00,
                tp=2510.00,
                magic=888999,
                comment="SMC_auto_x1",
                time_msc=1_717_236_000_000,
            )
            fake_entry_deal = SimpleNamespace(
                entry=0,
                type=0,
                volume=0.05,
                price=2500.00,
                profit=0.0,
                swap=0.0,
                commission=0.0,
                fee=0.0,
                time_msc=1_717_236_000_000,
                reason=0,
            )
            fake_exit_deal = SimpleNamespace(
                entry=1,
                type=1,
                volume=0.05,
                price=2503.50,
                profit=17.50,
                swap=0.0,
                commission=0.0,
                fee=0.0,
                time_msc=1_717_239_600_000,
                reason=0,
            )
            fake_mt5 = SimpleNamespace(
                ORDER_TYPE_BUY=0,
                ORDER_TYPE_SELL=1,
                TRADE_ACTION_DEAL=1,
                ORDER_TIME_GTC=0,
                ORDER_FILLING_IOC=1,
                TRADE_RETCODE_DONE=10009,
                DEAL_ENTRY_OUT=1,
                DEAL_ENTRY_INOUT=2,
                DEAL_ENTRY_OUT_BY=3,
                positions_get=MagicMock(return_value=[fake_mt5_pos]),
                order_send=MagicMock(return_value=SimpleNamespace(retcode=10009, comment="Done")),
                history_deals_get=MagicMock(return_value=[fake_entry_deal, fake_exit_deal]),
                symbol_info=MagicMock(return_value=SimpleNamespace(filling_mode=2, trade_tick_size=0.01)),
                account_info=MagicMock(return_value=SimpleNamespace(currency="USD")),
            )

            with patch("app.live_trading.mt5", fake_mt5), patch("app.live_trading.export_trade_history_md"):
                trade = live_svc.close_position(
                    "998877",
                    close_note="AGY phát hiện gãy cấu trúc LTF.",
                    close_meta={
                        "close_source": "agy_ai",
                        "close_reason_code": "STRUCTURE_INVALIDATED",
                        "close_note": "AGY phát hiện gãy cấu trúc LTF.",
                        "ai_score": 88.0,
                        "review_id": "CLOSE:X1:998877",
                        "model": "gemini-4-carbon",
                    },
                )

            self.assertEqual(trade.reason, "manual")
            sent_req = fake_mt5.order_send.call_args.args[0]
            self.assertEqual(sent_req["comment"], "AGY AI Close Live")
            note_row = store.get_close_note("998877")
            self.assertIsNotNone(note_row)
            assert note_row is not None
            self.assertEqual(note_row["close_source"], "agy_ai")
            self.assertIn("gãy cấu trúc LTF", note_row["close_note"])

    def test_same_symbol_sibling_conflict_classification_and_isolation(self) -> None:
        as_of = pd.Timestamp("2026-06-01T10:30:00Z")
        opened_at = pd.Timestamp("2026-06-01T09:30:00Z")
        htf_df = _make_ohlcv_df("2026-05-24T00:00:00Z", 60, "4h", 2500.0)
        mtf_df = _make_ohlcv_df("2026-05-29T00:00:00Z", 85, "1h", 2500.0)
        ltf_df = _make_ohlcv_df("2026-06-01T05:00:00Z", 80, "15min", 2500.0)

        p_multi_tf = build_position_close_review_payload(
            review_id="CLOSE:X1:p1",
            mode="paper",
            as_of=as_of,
            symbol="XAUUSDc",
            bid=2504.0,
            ask=2504.3,
            position_id="p1",
            side="buy",
            volume=0.05,
            entry_price=2500.0,
            stop_loss=2496.0,
            take_profit=2512.0,
            opened_at=opened_at,
            flow_id="X1",
            ltf_tf="15min",
            mtf_tf="1h",
            htf_tf="4h",
            htf_df=htf_df,
            mtf_df=mtf_df,
            ltf_df=ltf_df,
            sibling_open_positions=[
                {
                    "position_id": "p1",
                    "flow_id": "X1",
                    "mode": "paper",
                    "side": "buy",
                    "ltf_tf": "15min",
                    "entry_price": 2500.0,
                    "stop_loss": 2496.0,
                    "take_profit": 2512.0,
                },
                {
                    "position_id": "p5",
                    "flow_id": "X5",
                    "mode": "paper",
                    "strategy_kind": "sfp_sweep",
                    "side": "sell",
                    "ltf_tf": "5min",
                    "mtf_tf": "15min",
                    "htf_tf": "1h",
                    "entry_price": 2506.3,
                    "stop_loss": 2508.3,
                    "take_profit": 2501.0,
                    "unrealized_pnl": 10.0,
                },
            ],
        )
        exp_multi = p_multi_tf["position_context"]["same_symbol_exposure"]
        sibs_multi = p_multi_tf["position_context"]["sibling_open_positions_same_symbol"]
        self.assertEqual(exp_multi["conflict_type"], "OPPOSING_MULTI_TF_HEDGE")
        self.assertTrue(exp_multi["has_opposing_open"])
        self.assertEqual(exp_multi["opposing_multi_tf_count"], 1)
        self.assertEqual(exp_multi["opposing_same_tier_count"], 0)
        self.assertEqual(len(sibs_multi), 1)
        self.assertEqual(sibs_multi[0]["relation"], "opposing")
        self.assertEqual(sibs_multi[0]["timeframe_relation"], "sibling_faster_scalp")
        self.assertAlmostEqual(sibs_multi[0]["estimated_current_r"], 1.0, places=3)

        p_scalp_view = build_position_close_review_payload(
            review_id="CLOSE:X5:p5",
            mode="paper",
            as_of=as_of,
            symbol="XAUUSDc",
            bid=2504.0,
            ask=2504.3,
            position_id="p5",
            side="sell",
            volume=0.05,
            entry_price=2506.3,
            stop_loss=2508.3,
            take_profit=2501.0,
            opened_at=opened_at,
            flow_id="X5",
            ltf_tf="5min",
            mtf_tf="15min",
            htf_tf="1h",
            htf_df=htf_df,
            mtf_df=mtf_df,
            ltf_df=ltf_df,
            sibling_open_positions=[
                {
                    "position_id": "p1",
                    "flow_id": "X1",
                    "mode": "paper",
                    "side": "buy",
                    "ltf_tf": "15min",
                    "entry_price": 2500.0,
                    "stop_loss": 2496.0,
                    "take_profit": 2512.0,
                }
            ],
        )
        self.assertEqual(
            p_scalp_view["position_context"]["sibling_open_positions_same_symbol"][0]["timeframe_relation"],
            "sibling_slower_swing",
        )

        p_same_tier = build_position_close_review_payload(
            review_id="CLOSE:X1:p1b",
            mode="paper",
            as_of=as_of,
            symbol="XAUUSDc",
            bid=2504.0,
            ask=2504.3,
            position_id="p1",
            side="buy",
            volume=0.05,
            entry_price=2500.0,
            stop_loss=2496.0,
            take_profit=2512.0,
            opened_at=opened_at,
            flow_id="X1",
            ltf_tf="15min",
            htf_df=htf_df,
            mtf_df=mtf_df,
            ltf_df=ltf_df,
            sibling_open_positions=[
                {
                    "position_id": "p2",
                    "flow_id": "X2",
                    "mode": "paper",
                    "side": "sell",
                    "ltf_tf": "15min",
                    "entry_price": 2505.0,
                    "stop_loss": 2509.0,
                    "take_profit": 2498.0,
                }
            ],
        )
        self.assertEqual(
            p_same_tier["position_context"]["same_symbol_exposure"]["conflict_type"],
            "OPPOSING_SAME_TIER",
        )
        self.assertEqual(
            p_same_tier["position_context"]["same_symbol_exposure"]["opposing_same_tier_count"],
            1,
        )

        p_stack = build_position_close_review_payload(
            review_id="CLOSE:X1:p1c",
            mode="paper",
            as_of=as_of,
            symbol="XAUUSDc",
            bid=2504.0,
            ask=2504.3,
            position_id="p1",
            side="buy",
            volume=0.05,
            entry_price=2500.0,
            stop_loss=2496.0,
            take_profit=2512.0,
            opened_at=opened_at,
            flow_id="X1",
            ltf_tf="15min",
            htf_df=htf_df,
            mtf_df=mtf_df,
            ltf_df=ltf_df,
            sibling_open_positions=[
                {
                    "position_id": "p3",
                    "flow_id": "X3",
                    "mode": "paper",
                    "side": "buy",
                    "ltf_tf": "15min",
                    "entry_price": 2501.0,
                    "stop_loss": 2497.0,
                    "take_profit": 2513.0,
                }
            ],
        )
        self.assertEqual(
            p_stack["position_context"]["same_symbol_exposure"]["conflict_type"],
            "SAME_SIDE_STACK",
        )
        self.assertEqual(
            p_stack["position_context"]["same_symbol_exposure"]["same_side_open_count"],
            1,
        )

    def test_boss_manager_populates_sibling_context_and_isolates_other_symbols(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            tmp_dir = Path(tmp)
            as_of_msc = int(pd.Timestamp("2026-06-01T10:30:00Z").timestamp() * 1000)
            quote = Quote(
                symbol="XAUUSDc",
                time_msc=as_of_msc,
                bid=Decimal("2503.00"),
                ask=Decimal("2503.30"),
                cursor=f"{as_of_msc}:1",
            )
            frames = {
                "4h": _make_ohlcv_df("2026-05-20T00:00:00Z", 65, "4h", 2500.0),
                "1h": _make_ohlcv_df("2026-05-28T00:00:00Z", 95, "1h", 2500.0),
                "15min": _make_ohlcv_df("2026-05-31T12:00:00Z", 90, "15min", 2500.0),
            }
            md = _FakeMarketData(quote, frames)

            x1_store = PaperStore(tmp_dir / "x1.sqlite3")
            x1_store.initialize(initial_balance=Decimal("500"), leverage=500)
            x1_svc = PaperTradingService(x1_store, md, isolated_paper_label="X1")
            x1_svc.recovery_complete = True
            p_x1 = x1_svc.open_position(
                "XAUUSDc",
                "buy",
                Decimal("0.02"),
                Decimal("2496.00"),
                Decimal("2512.00"),
                origin="auto_x1",
            )

            x2_store = PaperStore(tmp_dir / "x2.sqlite3")
            x2_store.initialize(initial_balance=Decimal("500"), leverage=500)
            x2_svc = PaperTradingService(x2_store, md, isolated_paper_label="X2")
            x2_svc.recovery_complete = True
            p_x2 = x2_svc.open_position(
                "XAUUSDc",
                "sell",
                Decimal("0.02"),
                Decimal("2510.00"),
                Decimal("2492.00"),
                origin="auto_x2",
            )

            btc_pos = PaperPosition(
                position_id="btc-1",
                symbol="BTCUSDc",
                side="sell",
                volume=Decimal("0.01"),
                entry_price=Decimal("70000"),
                stop_loss=Decimal("71000"),
                take_profit=Decimal("68000"),
                opened_at_msc=as_of_msc - 600_000,
                margin_used=Decimal("10"),
            )
            fake_b1_store = SimpleNamespace(db_path=tmp_dir / "b1.sqlite3", get_open_positions=lambda: [btc_pos])

            fake_runners = {
                "X1": SimpleNamespace(
                    config=SimpleNamespace(
                        flow_id="X1",
                        symbol="XAUUSDc",
                        live_mode=False,
                        trigger_tf="15min",
                        setup_tf="1h",
                        macro_tf="4h",
                        poi_kind="smc_poi_stack",
                    ),
                    store=x1_store,
                    service=x1_svc,
                    _latest_closed_frames=frames,
                ),
                "X2": SimpleNamespace(
                    config=SimpleNamespace(
                        flow_id="X2",
                        symbol="XAUUSDc",
                        live_mode=False,
                        trigger_tf="15min",
                        setup_tf="1h",
                        macro_tf="4h",
                        poi_kind="ob_and_fvg",
                    ),
                    store=x2_store,
                    service=x2_svc,
                    _latest_closed_frames=frames,
                ),
                "B1": SimpleNamespace(
                    config=SimpleNamespace(
                        flow_id="B1",
                        symbol="BTCUSDc",
                        live_mode=False,
                        trigger_tf="15min",
                        setup_tf="1h",
                        macro_tf="4h",
                        poi_kind="smc_poi_stack",
                    ),
                    store=fake_b1_store,
                    service=None,
                    _latest_closed_frames={},
                ),
            }
            captured: list[dict] = []

            def _capture_runner(payload: dict, **_kwargs):
                captured.append(payload)
                return {
                    "review_id": payload["review_id"],
                    "position_id": payload["position_context"]["position_id"],
                    "decision": "HOLD_POSITION",
                    "close_urgency": "LOW",
                    "close_reason_code": "THESIS_INTACT",
                    "close_confidence_score": 40,
                    "close_reason": "",
                    "hold_reason": "Giữ lệnh thuận cấu trúc chính.",
                    "gate_failures": [],
                    "lookahead_check": {"future_data_found": False},
                }

            prompt_file = tmp_dir / "AI_Position_Close_Review.md"
            prompt_file.write_text("# Close Review Prompt", encoding="utf-8")
            boss = BossFlowManager(
                settings=Settings(telegram_bot_token="", telegram_chat_id=""),
                market_data=md,
                data_dir=tmp_dir,
                close_prompt_path=prompt_file,
                close_runner=_capture_runner,
            )
            boss.bind_runtime_sources(experimental_flows=SimpleNamespace(runners=fake_runners, journal_path=tmp_dir / "j.jsonl"))

            rec = boss.evaluate_position_close(position_id=p_x1.position_id, flow_id="X1", sync=True)
            self.assertEqual(len(captured), 1)
            p_ctx = captured[0]["position_context"]
            self.assertEqual(p_ctx["same_symbol_exposure"]["conflict_type"], "OPPOSING_SAME_TIER")
            sibs = p_ctx["sibling_open_positions_same_symbol"]
            self.assertEqual(len(sibs), 1)
            self.assertEqual(sibs[0]["flow_id"], "X2")
            self.assertEqual(sibs[0]["position_id"], p_x2.position_id)
            self.assertEqual(rec["same_symbol_conflict_type"], "OPPOSING_SAME_TIER")
            self.assertEqual(rec["sibling_opposing_count"], 1)


if __name__ == "__main__":
    unittest.main()

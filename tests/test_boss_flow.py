from __future__ import annotations

from datetime import datetime, timezone
from decimal import Decimal
import json
from pathlib import Path
import tempfile
import time
from types import SimpleNamespace
import unittest
from unittest.mock import patch

import pandas as pd

from app.boss_flow import (
    BossFlowManager,
    _extract_json_object,
    build_signal_review_payload,
    run_signal_review_with_agy,
)
from app.config import Settings
from tests.flow_test_support import create_isolated_experimental_flow_manager


def _make_ohlcv_df(start_iso: str, periods: int, freq: str, base_price: float = 100.0) -> pd.DataFrame:
    times = pd.date_range(start_iso, periods=periods, freq=freq, tz="UTC")
    rows = []
    for i, ts in enumerate(times):
        o = base_price + (i % 5) * 0.5
        h = o + 1.2 + (0.5 if i % 7 == 0 else 0.0)
        l = o - 1.1 - (0.5 if i % 6 == 0 else 0.0)
        c = o + (0.4 if i % 2 == 0 else -0.3)
        rows.append(
            {
                "datetime": ts,
                "open": o,
                "high": h,
                "low": l,
                "close": c,
                "tick_volume": 100 + i,
            }
        )
    return pd.DataFrame(rows)


class BossFlowTests(unittest.TestCase):
    def test_build_signal_review_payload_has_no_origin_entry_and_excludes_unclosed_candles(self) -> None:
        as_of = pd.Timestamp("2026-06-01T10:15:00Z")
        htf_df = _make_ohlcv_df("2026-05-25T00:00:00Z", 40, "4h", 2000.0)
        mtf_df = _make_ohlcv_df("2026-05-30T00:00:00Z", 60, "1h", 2000.0)
        ltf_df = _make_ohlcv_df("2026-06-01T06:00:00Z", 60, "5min", 2000.0)

        payload = build_signal_review_payload(
            signal_id="X1:pos-1",
            mode="live",
            as_of=as_of,
            symbol="XAUUSDc",
            bid=2004.8,
            ask=2005.15,
            htf_tf="4h",
            mtf_tf="1h",
            ltf_tf="5m",
            htf_df=htf_df,
            mtf_df=mtf_df,
            ltf_df=ltf_df,
        )

        self.assertEqual(payload["signal_id"], "X1:pos-1")
        self.assertEqual(payload["mode"], "live")
        self.assertNotIn("side", payload)
        self.assertNotIn("entry", payload)
        self.assertNotIn("stop_loss", payload)
        self.assertNotIn("take_profit", payload)
        self.assertEqual(payload["current_price"]["bid"], 2004.8)
        self.assertEqual(payload["current_price"]["ask"], 2005.15)
        self.assertAlmostEqual(payload["current_price"]["round_trip_cost"], 0.35, places=4)
        self.assertEqual(payload["market_type"], "cfd")
        self.assertEqual(payload["volume_type"], "tick")
        self.assertGreater(payload["timeframes"]["htf"]["atr"], 0.0)
        self.assertGreater(payload["timeframes"]["ltf"]["rsi"], 0.0)
        self.assertIn("liquidity", payload)
        self.assertIsInstance(payload["liquidity"]["pools"], list)
        self.assertTrue(len(payload["liquidity"]["pools"]) > 0)
        self.assertIsInstance(payload["liquidity"]["recent_reactions"], list)

        for tf_key in ("htf", "mtf", "ltf"):
            candles = payload["timeframes"][tf_key]["candles"]
            self.assertTrue(len(candles) > 0)
            for c in candles:
                self.assertLessEqual(pd.Timestamp(c[0]), as_of)

        fx_payload = build_signal_review_payload(
            signal_id="E1:pos-2",
            mode="paper",
            as_of=as_of,
            symbol="EURUSDc",
            bid=1.1000,
            ask=1.1002,
        )
        self.assertEqual(fx_payload["mode"], "paper")
        self.assertEqual(fx_payload["market_type"], "forex")

    def test_liquidity_context_detects_sweep_reject_around_pool(self) -> None:
        from app.smc_strategy import LiquidityPool

        as_of = pd.Timestamp("2026-06-01T10:15:00Z")
        ltf_df = _make_ohlcv_df("2026-06-01T08:00:00Z", 27, "5min", 2500.0)
        ltf_df.loc[ltf_df.index[-1], "low"] = 2497.0
        ltf_df.loc[ltf_df.index[-1], "close"] = 2500.2
        ltf_df.loc[ltf_df.index[-1], "high"] = 2501.0

        fake_pool = LiquidityPool(
            kind="pdl",
            price=2498.5,
            side="buy",
            formed_at=pd.Timestamp("2026-05-31T20:00:00Z"),
            touch_count=1,
            tolerance=0.0,
            priority=1,
            tier="major",
            name="PDL (2498.5)",
            score=3.2,
            confluence_tags=("ext:pdl",),
            source_tf="1d",
        )
        with patch("app.liquidity_context.get_external_liquidity_pools", return_value=[fake_pool]):
            payload = build_signal_review_payload(
                signal_id="X1:liq-1",
                mode="paper",
                as_of=as_of,
                symbol="XAUUSDc",
                bid=2500.1,
                ask=2500.4,
                ltf_tf="5m",
                ltf_df=ltf_df,
            )

        reactions = payload["liquidity"]["recent_reactions"]
        self.assertTrue(
            any(
                r["pool_name"] == "PDL (2498.5)" and r["reaction"] == "sweep_reject" and r["bars_ago"] == 0
                for r in reactions
            )
        )
        self.assertTrue(
            any(r["pool_side"] == "buy" for r in reactions)
        )

    def test_extract_json_object_variants(self) -> None:
        direct = '{"decision": "ENTER_NOW", "total_score": 82}'
        self.assertEqual(_extract_json_object(direct)["decision"], "ENTER_NOW")

        wrapped = json.dumps(
            {"response": '```json\n{"signal_id": "s1", "decision": "NO_SETUP", "total_score": 40}\n```'}
        )
        self.assertEqual(_extract_json_object(wrapped)["decision"], "NO_SETUP")

    def test_run_signal_review_with_agy_invokes_cli_with_prompt_and_payload(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            prompt_file = Path(tmp) / "AI_Signal_Review.md"
            prompt_file.write_text("# AI Signal Review\nSYSTEM_PROMPT_MARKER", encoding="utf-8")

            captured: dict[str, object] = {}

            def _fake_run(cmd, input, capture_output, text, encoding, timeout, cwd=None):
                captured["cmd"] = cmd
                captured["stdin"] = input
                captured["timeout"] = timeout
                captured["cwd"] = cwd
                result_payload = {
                    "signal_id": "L1:1",
                    "decision": "ENTER_NOW",
                    "total_score": 80,
                    "setup": {
                        "side": "long",
                        "entry": 2500.4,
                        "stop_loss": 2495.0,
                        "take_profit": 2514.0,
                        "net_rr": 2.38,
                    },
                }
                ndjson_out = "\n".join(
                    [
                        json.dumps({"event": "init", "conversation_id": "cid-1"}),
                        json.dumps(
                            {
                                "event": "result",
                                "result": {
                                    "status": "SUCCESS",
                                    "response": json.dumps(result_payload),
                                },
                            }
                        ),
                    ]
                )
                return SimpleNamespace(returncode=0, stdout=ndjson_out, stderr="")

            with patch("app.boss_flow.shutil.which", return_value="agy.exe"), patch(
                "app.boss_flow.subprocess.run", side_effect=_fake_run
            ):
                res = run_signal_review_with_agy(
                    {"signal_id": "L1:1", "mode": "paper"},
                    prompt_path=prompt_file,
                    model="gemini-4-carbon",
                )

            self.assertEqual(res["decision"], "ENTER_NOW")
            self.assertEqual(res["setup"]["side"], "long")
            cmd = list(captured["cmd"])
            self.assertIn("--input-format", cmd)
            self.assertIn("--output-format", cmd)
            self.assertIn("stream-json", cmd)
            self.assertNotIn("-p", cmd)
            self.assertIn("--model", cmd)
            self.assertIn("--effort", cmd)
            self.assertEqual(cmd[cmd.index("--effort") + 1], "medium")
            self.assertIn("--print-timeout", cmd)
            self.assertEqual(cmd[cmd.index("--print-timeout") + 1], "240s")
            self.assertEqual(captured["timeout"], 255)
            self.assertIsNotNone(captured["cwd"])
            self.assertNotEqual(Path(str(captured["cwd"])).resolve(), Path.cwd().resolve())
            stdin_lines = str(captured["stdin"]).splitlines()
            self.assertEqual(len(stdin_lines), 1)
            msg_obj = json.loads(stdin_lines[0])
            self.assertEqual(msg_obj["event"], "user")
            content = msg_obj["message"]["content"]
            self.assertIn("SYSTEM_PROMPT_MARKER", content)
            self.assertIn('"signal_id": "L1:1"', content)

    def test_run_signal_review_with_agy_raises_on_stream_error_event(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            prompt_file = Path(tmp) / "AI_Signal_Review.md"
            prompt_file.write_text("# AI Signal Review", encoding="utf-8")
            ndjson_err = json.dumps(
                {
                    "event": "result",
                    "result": {
                        "status": "ERROR",
                        "response": "",
                        "error": "invalid stream payload",
                    },
                }
            )
            fake_proc = SimpleNamespace(returncode=0, stdout=ndjson_err, stderr="")
            with patch("app.boss_flow.shutil.which", return_value="agy.exe"), patch(
                "app.boss_flow.subprocess.run", return_value=fake_proc
            ):
                with self.assertRaisesRegex(ValueError, "invalid stream payload"):
                    run_signal_review_with_agy({"signal_id": "s1"}, prompt_path=prompt_file)

    def test_run_signal_review_with_agy_raises_when_missing_binary(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            prompt_file = Path(tmp) / "AI_Signal_Review.md"
            prompt_file.write_text("# AI Signal Review", encoding="utf-8")
            with patch("app.boss_flow.shutil.which", return_value=None):
                with self.assertRaises(ValueError):
                    run_signal_review_with_agy({"signal_id": "s1"}, prompt_path=prompt_file)

    def test_boss_executes_ai_proposed_setup_independently_on_paper_and_live(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            data_dir = root / "data"
            prompt_file = root / "prompts" / "AI_Signal_Review.md"
            prompt_file.parent.mkdir(parents=True, exist_ok=True)
            prompt_file.write_text("# Prompt", encoding="utf-8")

            quote = SimpleNamespace(
                symbol="XAUUSDc",
                bid=Decimal("2500.0"),
                ask=Decimal("2500.4"),
                time_msc=1_780_000_000_000,
                cursor=1,
            )
            fake_md = SimpleNamespace(
                connected=True,
                settings=Settings(),
                get_latest_quote=lambda _sym: quote,
                set_watchlist=lambda _syms: None,
            )
            live_calls: list[tuple[object, ...]] = []

            class _FakeLive:
                def open_position_with_risk(self, symbol, side, stop, tp, *, origin=""):
                    live_calls.append((symbol, side, stop, tp, origin))
                    return SimpleNamespace(
                        position_id="live-boss-1",
                        entry_price=Decimal("2500.0"),
                        stop_loss=stop,
                        take_profit=tp,
                    )

            decisions = [
                {
                    "signal_id": "X1:1",
                    "decision": "NO_SETUP",
                    "total_score": 45,
                    "setup": None,
                    "gate_failures": [],
                    "lookahead_check": {"future_data_found": False},
                },
                {
                    "signal_id": "X1:2",
                    "decision": "ENTER_NOW",
                    "total_score": 82,
                    "setup": {
                        "side": "long",
                        "entry": 2500.4,
                        "stop_loss": 2495.0,
                        "take_profit": 2514.0,
                        "net_rr": 2.38,
                        "setup_reason": "Sweep đáy LTF",
                    },
                    "gate_failures": [],
                    "lookahead_check": {"future_data_found": False},
                },
                {
                    "signal_id": "X1:3",
                    "decision": "ENTER_NOW",
                    "total_score": 88,
                    "setup": {
                        "side": "short",
                        "entry": 2500.0,
                        "stop_loss": 2505.0,
                        "take_profit": 2488.0,
                        "net_rr": 2.20,
                        "setup_reason": "Sweep đỉnh MTF",
                    },
                    "gate_failures": [],
                    "lookahead_check": {"future_data_found": False},
                },
            ]

            boss = BossFlowManager(
                settings=Settings(),
                market_data=fake_md,
                live_executor=_FakeLive(),
                root_dir=root,
                data_dir=data_dir,
                prompt_path=prompt_file,
                runner=lambda _p, **_kw: decisions.pop(0),
            )
            fake_paper_calls: list[tuple[object, ...]] = []

            def _fake_paper_open(symbol, side, stop, tp):
                fake_paper_calls.append((symbol, side, stop, tp))
                return SimpleNamespace(
                    position_id="paper-boss-1",
                    entry_price=Decimal("2500.4"),
                    stop_loss=stop,
                    take_profit=tp,
                )

            boss.service = SimpleNamespace(
                open_position_with_risk=_fake_paper_open,
                process_tick=lambda _q: None,
            )

            base_payload = {
                "signal_id": "X1:1",
                "mode": "paper",
                "symbol": "XAUUSDc",
                "current_price": {"bid": 2500.0, "ask": 2500.4, "mid": 2500.2, "round_trip_cost": 0.4},
                "min_net_rr": 1.5,
            }

            rec1 = boss.process_event({"flow_id": "X1", "payload": dict(base_payload)})
            self.assertFalse(rec1["execution"]["executed"])
            self.assertEqual(len(fake_paper_calls), 0)

            with patch("app.liquidity_context.check_news_blackout", return_value=None):
                rec2 = boss.process_event(
                    {"flow_id": "X1", "payload": {**base_payload, "signal_id": "X1:2"}}
                )
            self.assertTrue(rec2["execution"]["executed"])
            self.assertEqual(rec2["execution"]["mode"], "paper")
            self.assertEqual(rec2["execution"]["side"], "buy")
            self.assertEqual(fake_paper_calls[0][1], "buy")
            self.assertEqual(fake_paper_calls[0][2], Decimal("2495.0"))
            self.assertEqual(fake_paper_calls[0][3], Decimal("2514.0"))

            boss.update_config(live_mode=True)
            with patch("app.liquidity_context.check_news_blackout", return_value=None):
                rec3 = boss.process_event(
                    {"flow_id": "X1", "payload": {**base_payload, "signal_id": "X1:3"}}
                )
            self.assertTrue(rec3["execution"]["executed"])
            self.assertEqual(rec3["execution"]["mode"], "live")
            self.assertEqual(rec3["execution"]["side"], "sell")
            self.assertEqual(live_calls[0][1], "sell")
            self.assertEqual(live_calls[0][2], Decimal("2505.0"))
            self.assertEqual(live_calls[0][3], Decimal("2488.0"))
            self.assertEqual(live_calls[0][4], "flow_BOSS")
            self.assertEqual(boss.status()["executed_count"], 2)

    def test_boss_flow_manager_async_queue_and_disable_toggle(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            data_dir = root / "data"
            prompt_file = root / "prompts" / "AI_Signal_Review.md"
            prompt_file.parent.mkdir(parents=True, exist_ok=True)
            prompt_file.write_text("# Prompt", encoding="utf-8")

            boss = BossFlowManager(
                settings=Settings(),
                root_dir=root,
                data_dir=data_dir,
                prompt_path=prompt_file,
                runner=lambda p, **_kw: {
                    "signal_id": p["signal_id"],
                    "decision": "WAIT_SETUP",
                    "total_score": 65,
                    "setup": None,
                },
            )
            boss.start()
            self.assertTrue(
                boss.enqueue_entry(
                    {
                        "flow_id": "L1",
                        "payload": {"signal_id": "L1:101", "mode": "live", "symbol": "XAUUSDc"},
                    }
                )
            )
            deadline = time.monotonic() + 5.0
            while time.monotonic() < deadline and boss.status()["processed_count"] < 1:
                time.sleep(0.05)
            boss.stop()
            self.assertEqual(boss.status()["processed_count"], 1)

            cfg = boss.update_config(enabled=False, model="gemini-4-neon", notify_telegram=False)
            self.assertFalse(cfg["enabled"])
            self.assertFalse(boss.enqueue_entry({"flow_id": "L2", "payload": {"signal_id": "L2:3"}}))

    def test_experimental_runner_notifies_boss_without_origin_entry(self) -> None:
        from app.experimental_flows import ExperimentalFlowConfig, ExperimentalFlowRunner
        from app.smc_strategy import SMCZone

        with tempfile.TemporaryDirectory() as tmp:
            db_path = Path(tmp) / "flow.db"
            cfg = ExperimentalFlowConfig(
                flow_id="T1",
                name="Test T1",
                symbol="XAUUSDc",
                trigger_tf="5m",
                setup_tf="1h",
                macro_tf="4h",
                poi_kind="fvg_sweep",
                db_path=str(db_path),
            )
            fake_md = SimpleNamespace(connected=False)
            captured: list[dict[str, object]] = []
            fake_boss = SimpleNamespace(enqueue_entry=lambda ev: captured.append(ev) or True)
            runner = ExperimentalFlowRunner(
                cfg,
                fake_md,
                Settings(),
                boss_flow=fake_boss,
            )
            now_msc = int(datetime(2026, 6, 1, 10, 15, tzinfo=timezone.utc).timestamp() * 1000)
            quote = SimpleNamespace(
                symbol="XAUUSDc",
                bid=Decimal("2500.0"),
                ask=Decimal("2500.4"),
                time_msc=now_msc,
                cursor=1,
            )
            runner._latest_closed_frames = {
                "4h": _make_ohlcv_df("2026-05-25T00:00:00Z", 30, "4h", 2500.0),
                "1h": _make_ohlcv_df("2026-05-30T00:00:00Z", 30, "1h", 2500.0),
                "5m": _make_ohlcv_df("2026-06-01T07:00:00Z", 30, "5min", 2500.0),
            }
            pos = SimpleNamespace(
                position_id="p-live-1",
                side="buy",
                entry_price=Decimal("2500.4"),
                stop_loss=Decimal("2495.0"),
                take_profit=Decimal("2512.0"),
            )
            zone = SMCZone(
                kind="fvg",
                side="buy",
                lower=Decimal("2498.0"),
                upper=Decimal("2501.0"),
                formed_at=pd.Timestamp("2026-06-01T10:00:00Z"),
            )
            runner._notify_boss_entry(
                pos=pos,
                quote=quote,
                trig_df=runner._latest_closed_frames["5m"],
                setup_df=runner._latest_closed_frames["1h"],
                zone=zone,
                use_live=True,
                origin_tag="flow_T1",
            )
            self.assertEqual(len(captured), 1)
            self.assertEqual(captured[0]["flow_id"], "T1")
            self.assertNotIn("side", captured[0]["payload"])
            self.assertNotIn("entry", captured[0]["payload"])
            self.assertEqual(captured[0]["payload"]["current_price"]["bid"], 2500.0)
            self.assertEqual(captured[0]["payload"]["current_price"]["ask"], 2500.4)

    def test_boss_optimizations_cooldown_max_open_be_news_watch_and_stats(self) -> None:
        from app.smc_strategy import LiquidityPool

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            data_dir = root / "data"
            prompt_file = root / "prompts" / "AI_Signal_Review.md"
            prompt_file.parent.mkdir(parents=True, exist_ok=True)
            prompt_file.write_text("# Prompt", encoding="utf-8")

            ltf_df = _make_ohlcv_df("2026-06-01T08:00:00Z", 27, "5min", 2500.0)
            mtf_df = _make_ohlcv_df("2026-05-30T00:00:00Z", 40, "1h", 2500.0)
            htf_df = _make_ohlcv_df("2026-05-25T00:00:00Z", 40, "4h", 2500.0)
            payload = build_signal_review_payload(
                signal_id="OPT:1",
                mode="paper",
                as_of=pd.Timestamp("2026-06-01T10:15:00Z"),
                symbol="XAUUSDc",
                bid=2500.0,
                ask=2500.4,
                htf_df=htf_df,
                mtf_df=mtf_df,
                ltf_df=ltf_df,
            )
            self.assertIn("market_context", payload)
            self.assertLessEqual(len(payload["timeframes"]["htf"]["candles"]), 35)
            self.assertLessEqual(len(payload["timeframes"]["mtf"]["candles"]), 35)
            self.assertLessEqual(len(payload["timeframes"]["ltf"]["candles"]), 45)

            boss = BossFlowManager(
                settings=Settings(),
                root_dir=root,
                data_dir=data_dir,
                prompt_path=prompt_file,
                runner=lambda p, **_kw: {
                    "signal_id": p["signal_id"],
                    "decision": "WAIT_SETUP",
                    "total_score": 66,
                    "setup": None,
                },
            )
            boss.update_config(cooldown_seconds=300, max_open_per_symbol=1, watch_wait_bars=3)
            boss.start()
            first = boss.enqueue_entry({"flow_id": "X1", "payload": payload})
            second = boss.enqueue_entry({"flow_id": "X5", "payload": payload})
            self.assertTrue(first)
            self.assertFalse(second)
            deadline = time.monotonic() + 5.0
            while time.monotonic() < deadline and boss.status()["processed_count"] < 1:
                time.sleep(0.05)
            boss.stop()
            self.assertEqual(boss.status()["deduped_count"], 1)
            self.assertIn("xauusdc", boss.status()["watch_symbols"])

            updated_ltf = _make_ohlcv_df("2026-06-01T08:05:00Z", 27, "5min", 2500.0)
            updated_ltf.loc[updated_ltf.index[-1], "low"] = 2497.0
            updated_ltf.loc[updated_ltf.index[-1], "close"] = 2500.2
            fake_pool = LiquidityPool(
                kind="pdl",
                price=2498.5,
                side="buy",
                formed_at=pd.Timestamp("2026-05-31T20:00:00Z"),
                touch_count=1,
                tolerance=0.0,
                priority=1,
                tier="major",
                name="PDL (2498.5)",
                score=3.2,
                confluence_tags=("ext:pdl",),
                source_tf="1d",
            )
            boss.market_data = SimpleNamespace(
                get_closed_frames=lambda _sym: {"4h": htf_df, "1h": mtf_df, "5m": updated_ltf},
                get_latest_quote=lambda _sym: None,
            )
            next_quote = SimpleNamespace(
                symbol="XAUUSDc",
                bid=Decimal("2500.1"),
                ask=Decimal("2500.4"),
                time_msc=int(pd.Timestamp("2026-06-01T10:20:00Z").timestamp() * 1000),
            )
            enqueued_watch: list[dict[str, object]] = []
            with patch("app.liquidity_context.get_external_liquidity_pools", return_value=[fake_pool]), patch.object(
                boss, "enqueue_entry", side_effect=lambda ev: enqueued_watch.append(ev) or True
            ):
                boss._evaluate_wait_watch_on_tick(next_quote)
            self.assertEqual(len(enqueued_watch), 1)
            self.assertTrue(enqueued_watch[0].get("bypass_cooldown"))

            sl_updates: list[tuple[str, Decimal]] = []
            open_pos = SimpleNamespace(
                position_id="bp-1",
                symbol="XAUUSDc",
                side="buy",
                volume=Decimal("0.1"),
                entry_price=Decimal("2500.0"),
                stop_loss=Decimal("2495.0"),
                take_profit=Decimal("2510.0"),
            )
            hist_trade = SimpleNamespace(
                position=SimpleNamespace(
                    position_id="bp-old",
                    symbol="XAUUSDc",
                    side="buy",
                    entry_price=Decimal("2490.0"),
                ),
                exit_price=Decimal("2500.0"),
                reason="take_profit",
                realized_pnl=Decimal("100.0"),
            )
            boss.store = SimpleNamespace(
                get_open_positions=lambda: [open_pos],
                get_history=lambda limit=200: [hist_trade],
                get_account_snapshot=lambda: SimpleNamespace(balance=Decimal("10100.0")),
                update_position_stop_loss=lambda pid, sl: sl_updates.append((pid, sl)),
            )
            be_quote = SimpleNamespace(symbol="XAUUSDc", bid=Decimal("2505.5"), ask=Decimal("2505.9"))
            boss._manage_break_even_on_tick(be_quote)
            self.assertEqual(sl_updates, [("bp-1", Decimal("2500.0"))])

            with patch("app.liquidity_context.check_news_blackout", return_value="CPI Red News"):
                blocked_exec = boss._execute_boss_entry(
                    {
                        "symbol": "XAUUSDc",
                        "as_of": "2026-06-01T10:15:00Z",
                        "current_price": {"bid": 2500.0, "ask": 2500.4, "round_trip_cost": 0.4},
                    },
                    {
                        "decision": "ENTER_NOW",
                        "total_score": 85,
                        "setup": {"side": "long", "stop_loss": 2495.0, "take_profit": 2515.0},
                    },
                )
            self.assertFalse(blocked_exec["executed"])
            self.assertIn("max_open_per_symbol", blocked_exec["reason"])

            boss.update_config(max_open_per_symbol=2)
            with patch("app.liquidity_context.check_news_blackout", return_value="CPI Red News"):
                news_blocked = boss._execute_boss_entry(
                    {
                        "symbol": "XAUUSDc",
                        "as_of": "2026-06-01T10:15:00Z",
                        "current_price": {"bid": 2500.0, "ask": 2500.4, "round_trip_cost": 0.4},
                    },
                    {
                        "decision": "ENTER_NOW",
                        "total_score": 85,
                        "setup": {"side": "long", "stop_loss": 2495.0, "take_profit": 2515.0},
                    },
                )
            self.assertFalse(news_blocked["executed"])
            self.assertIn("news_blackout", news_blocked["reason"])

            perf = boss.status()["performance"]
            self.assertEqual(perf["closed_count"], 1)
            self.assertEqual(perf["winrate_pct"], 100.0)
            self.assertEqual(perf["net_pnl"], 100.0)

    def test_boss_default_initial_balance_matches_flow_constant(self) -> None:
        from app.configs import FLOW_PAPER_INITIAL_BALANCE

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            data_dir = root / "data"
            prompt_file = root / "prompts" / "AI_Signal_Review.md"
            prompt_file.parent.mkdir(parents=True, exist_ok=True)
            prompt_file.write_text("# Prompt", encoding="utf-8")
            fake_md = SimpleNamespace(connected=False)
            boss = BossFlowManager(
                settings=Settings(),
                market_data=fake_md,
                root_dir=root,
                data_dir=data_dir,
                prompt_path=prompt_file,
                runner=lambda _p, **_kw: {},
            )
            self.assertEqual(boss.store.get_account().balance, Decimal(str(FLOW_PAPER_INITIAL_BALANCE)))

    def test_sync_all_paper_balances_to_live_syncs_all_flows_and_boss_without_conversion(self) -> None:
        from app.main import sync_all_paper_balances_to_live
        from app.paper_store import PaperStore
        from app.paper_trading import PaperPosition, PaperTrade

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            l1_store = PaperStore(root / "l1.sqlite3")
            l1_store.initialize(initial_balance=Decimal("40.0"), leverage=500)
            l2_store = PaperStore(root / "l2.sqlite3")
            l2_store.initialize(initial_balance=Decimal("40.0"), leverage=500)
            boss_store = PaperStore(root / "boss.db")
            boss_store.initialize(initial_balance=Decimal("10000"), leverage=500)
            exp_store = PaperStore(root / "x1.sqlite3")
            exp_store.initialize(initial_balance=Decimal("40.0"), leverage=500)

            trade_pos = PaperPosition(
                position_id="p-hist-1",
                symbol="XAUUSDc",
                side="buy",
                volume=Decimal("0.01"),
                entry_price=Decimal("2500.0"),
                stop_loss=Decimal("2490.0"),
                take_profit=Decimal("2520.0"),
                opened_at_msc=1700000000000,
                margin_used=Decimal("5.0"),
            )
            exp_store.open_position(trade_pos, origin="auto_x1")
            closed_trade = PaperTrade(
                position=trade_pos,
                exit_price=Decimal("2520.0"),
                closed_at_msc=1700000060000,
                reason="take_profit",
                realized_pnl=Decimal("20.0"),
            )
            exp_store.close_position("p-hist-1", closed_trade)

            broken_store = SimpleNamespace(
                db_path=root / "broken.sqlite3",
                reset_balance_and_baseline=lambda **_kw: (_ for _ in ()).throw(RuntimeError("db locked")),
            )

            l1_svc = SimpleNamespace(account_currency="USD")
            l2_svc = SimpleNamespace(account_currency="USD")
            boss_svc = SimpleNamespace(account_currency="USD")
            exp_svc = SimpleNamespace(account_currency="USD")

            app_obj = SimpleNamespace(
                state=SimpleNamespace(
                    live_service=SimpleNamespace(
                        live_account_snapshot=lambda: {
                            "ok": True,
                            "error": None,
                            "balance": 4321.55,
                            "equity": 4320.10,
                            "currency": "USC",
                        }
                    ),
                    l1_stores_by_symbol={"xauusdc": l1_store},
                    l2_stores_by_symbol={"xauusdc": l2_store},
                    l1_services_by_symbol={"xauusdc": l1_svc},
                    l2_services_by_symbol={"xauusdc": l2_svc},
                    boss_flow=SimpleNamespace(store=boss_store, service=boss_svc),
                    experimental_flows=SimpleNamespace(
                        runners={
                            "X1": SimpleNamespace(store=exp_store, service=exp_svc),
                            "X1_DUP": SimpleNamespace(store=exp_store, service=exp_svc),
                            "BAD": SimpleNamespace(store=broken_store, service=None),
                        }
                    ),
                )
            )

            res = sync_all_paper_balances_to_live(app_obj)
            self.assertTrue(res["ok"])
            self.assertEqual(res["balance"], 4321.55)
            self.assertEqual(res["currency"], "USC")
            self.assertEqual(res["synced_count"], 4)
            self.assertEqual(len(res["errors"]), 1)

            for svc in (l1_svc, l2_svc, boss_svc, exp_svc):
                self.assertEqual(svc.account_currency, "USC")

            for st in (l1_store, l2_store, boss_store, exp_store):
                self.assertEqual(st.get_account().balance, Decimal("4321.55"))
                self.assertEqual(st.get_auto_state().baseline_equity, Decimal("4321.55"))
                self.assertEqual(st.get_auto_state().baseline_date, res["baseline_date"])
            self.assertEqual(len(exp_store.get_history(limit=10)), 1)

            app_obj.state.live_service = SimpleNamespace(
                live_account_snapshot=lambda: {"ok": False, "error": "mt5_offline", "balance": None, "currency": None}
            )
            res_off = sync_all_paper_balances_to_live(app_obj)
            self.assertFalse(res_off["ok"])
            self.assertEqual(boss_store.get_account().balance, Decimal("4321.55"))

            app_obj.state.live_service = SimpleNamespace(
                live_account_snapshot=lambda: {"ok": True, "error": None, "balance": 0.0, "currency": "USC"}
            )
            res_zero = sync_all_paper_balances_to_live(app_obj)
            self.assertFalse(res_zero["ok"])
            self.assertEqual(res_zero["error"], "non_positive_live_balance")
            self.assertEqual(boss_store.get_account().balance, Decimal("4321.55"))

            app_obj.state.live_service = SimpleNamespace(
                live_account_snapshot=lambda: {"ok": True, "error": None, "balance": "not-a-number", "currency": "USC"}
            )
            res_bad = sync_all_paper_balances_to_live(app_obj)
            self.assertFalse(res_bad["ok"])
            self.assertEqual(res_bad["error"], "invalid_live_balance")
            self.assertEqual(boss_store.get_account().balance, Decimal("4321.55"))

            app_obj.state.live_service = None
            res_none = sync_all_paper_balances_to_live(app_obj)
            self.assertFalse(res_none["ok"])
            self.assertEqual(res_none["error"], "live_service_unavailable")

    def test_manual_boss_trigger_bypasses_cooldown_excludes_unclosed_bars_and_preserves_watch_origin(self) -> None:
        from app.experimental_flows import FlowManager
        from app.ohlcv_store import ParquetOHLCVStore
        from app.paper_store import PaperStore

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            data_dir = root / "data"
            ohlcv_dir = data_dir / "ohlcv"
            prompt_file = root / "prompts" / "AI_Signal_Review.md"
            prompt_file.parent.mkdir(parents=True, exist_ok=True)
            prompt_file.write_text("# Prompt", encoding="utf-8")

            as_of_ts = pd.Timestamp("2026-06-01T10:15:00Z")
            as_of_msc = int(as_of_ts.timestamp() * 1000)
            quote = SimpleNamespace(
                symbol="XAUUSDc",
                bid=Decimal("2500.10"),
                ask=Decimal("2500.45"),
                time_msc=as_of_msc,
                cursor=1,
            )

            cfg_db = data_dir / "paper_trading.sqlite3"
            store = PaperStore(cfg_db)
            store.initialize()
            settings = Settings(_env_file=None, paper_db_path=str(cfg_db), ohlcv_dir=str(ohlcv_dir))
            fake_md = SimpleNamespace(
                connected=False,
                settings=settings,
                get_latest_quote=lambda sym: quote if sym.upper().startswith("XAU") else None,
                set_watchlist=lambda _syms: None,
            )

            seen_payloads: list[dict[str, object]] = []
            boss = BossFlowManager(
                settings=settings,
                root_dir=root,
                data_dir=data_dir,
                prompt_path=prompt_file,
                runner=lambda p, **_kw: (
                    seen_payloads.append(p)
                    or {
                        "signal_id": p["signal_id"],
                        "decision": "WAIT_SETUP",
                        "total_score": 70,
                        "setup": None,
                    }
                ),
            )
            boss.update_config(cooldown_seconds=300, watch_wait_bars=3)

            mgr = create_isolated_experimental_flow_manager(
                root, FlowManager, fake_md, settings, config_store=store, boss_flow=boss
            )
            x1 = mgr.runners["X1"]
            x1_ltf = x1.config.trigger_tf
            x1_mtf = x1.config.setup_tf
            x1_htf = x1.config.macro_tf

            def _freq_for(tf: str) -> str:
                if tf.endswith("min"):
                    return tf
                if tf.endswith("m"):
                    return f"{tf[:-1]}min"
                return tf

            htf_df = _make_ohlcv_df("2026-05-20T00:00:00Z", 80, _freq_for(x1_htf), 2500.0)
            mtf_df = _make_ohlcv_df("2026-05-28T00:00:00Z", 120, _freq_for(x1_mtf), 2500.0)
            ltf_df = _make_ohlcv_df("2026-06-01T02:00:00Z", 90, _freq_for(x1_ltf), 2500.0)
            x1._latest_closed_frames = {x1_htf: htf_df, x1_mtf: mtf_df, x1_ltf: ltf_df}

            auto_queued = boss.enqueue_entry(
                {
                    "flow_id": "X1",
                    "payload": {"signal_id": "X1:auto-1", "mode": "paper", "symbol": "XAUUSDc"},
                }
            )
            self.assertTrue(auto_queued)
            auto_deduped = boss.enqueue_entry(
                {
                    "flow_id": "X1",
                    "payload": {"signal_id": "X1:auto-2", "mode": "paper", "symbol": "XAUUSDc"},
                }
            )
            self.assertFalse(auto_deduped)

            res = mgr.trigger_boss_manual("x1")
            self.assertEqual(res["status"], "queued")
            self.assertEqual(res["flow_id"], "X1")
            self.assertEqual(res["boss_trigger_id"], "MANUAL(X1)")
            self.assertEqual(res["signal_id"], f"MANUAL:X1:{as_of_msc}")
            self.assertEqual(res["symbol"], "XAUUSDc")

            deadline = time.monotonic() + 5.0
            while time.monotonic() < deadline and boss.status()["processed_count"] < 2:
                time.sleep(0.05)
            boss.stop()

            self.assertEqual(boss.status()["processed_count"], 2)
            manual_payload = next(p for p in seen_payloads if str(p["signal_id"]).startswith("MANUAL:X1:"))
            self.assertNotIn("side", manual_payload)
            self.assertNotIn("entry", manual_payload)
            self.assertNotIn("stop_loss", manual_payload)
            self.assertNotIn("take_profit", manual_payload)
            for slot in ("htf", "mtf", "ltf"):
                candles = manual_payload["timeframes"][slot]["candles"]
                self.assertTrue(len(candles) > 0)
                for c in candles:
                    self.assertLessEqual(pd.Timestamp(c[0]), as_of_ts)

            self.assertEqual(boss._watch_list["xauusdc"]["flow_id"], "X1")
            reviews = boss.recent_reviews(limit=5)
            manual_rec = next(r for r in reviews if r.get("flow_id") == "MANUAL(X1)")
            self.assertEqual(manual_rec.get("trigger_source"), "manual")

            mgr.update_flow_config("X5", enabled=False)
            x5 = mgr.runners["X5"]
            x5._latest_closed_frames = {}
            x1._latest_closed_frames = {}
            ohlcv_store = ParquetOHLCVStore(str(ohlcv_dir))
            for tf_k in {x5.config.trigger_tf, x5.config.setup_tf, x5.config.macro_tf}:
                ohlcv_store.save_frame(
                    tf_k,
                    "XAUUSDc",
                    _make_ohlcv_df("2026-05-20T00:00:00Z", 260, _freq_for(tf_k), 2500.0),
                )

            captured_paused: list[dict[str, object]] = []
            paused_boss = SimpleNamespace(
                is_enabled=lambda: True,
                queue_size=lambda: len(captured_paused),
                enqueue_entry=lambda ev: captured_paused.append(ev) or True,
            )
            mgr.boss_flow = paused_boss
            x5.boss_flow = paused_boss
            res_paused = mgr.trigger_boss_manual("X5")
            self.assertEqual(res_paused["status"], "queued")
            self.assertEqual(res_paused["flow_id"], "X5")
            self.assertEqual(len(captured_paused), 1)
            self.assertTrue(captured_paused[0]["bypass_cooldown"])
            self.assertEqual(captured_paused[0]["origin_flow_id"], "X5")

    def test_manual_boss_trigger_fail_closed_cases(self) -> None:
        from app.experimental_flows import FlowManager
        from app.paper_store import PaperStore

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            cfg_db = root / "paper_trading.sqlite3"
            store = PaperStore(cfg_db)
            store.initialize()
            settings = Settings(_env_file=None, paper_db_path=str(cfg_db), ohlcv_dir=str(root / "empty_ohlcv"))

            quote_holder: dict[str, object | None] = {
                "quote": SimpleNamespace(
                    symbol="XAUUSDc",
                    bid=Decimal("2500.0"),
                    ask=Decimal("2500.3"),
                    time_msc=int(pd.Timestamp("2026-06-01T10:15:00Z").timestamp() * 1000),
                )
            }
            fake_md = SimpleNamespace(
                connected=False,
                settings=settings,
                get_latest_quote=lambda _sym: quote_holder["quote"],
                set_watchlist=lambda _syms: None,
            )
            mgr = create_isolated_experimental_flow_manager(
                root, FlowManager, fake_md, settings, config_store=store, boss_flow=None
            )

            with self.assertRaises(LookupError):
                mgr.trigger_boss_manual("NO_SUCH_FLOW")

            with self.assertRaisesRegex(RuntimeError, "chưa được khởi tạo"):
                mgr.trigger_boss_manual("X1")

            disabled_boss = SimpleNamespace(is_enabled=lambda: False, enqueue_entry=lambda _e: False)
            mgr.boss_flow = disabled_boss
            mgr.runners["X1"].boss_flow = disabled_boss
            with self.assertRaisesRegex(ValueError, "TẮT"):
                mgr.trigger_boss_manual("X1")

            enabled_boss = SimpleNamespace(is_enabled=lambda: True, enqueue_entry=lambda _e: True, queue_size=lambda: 1)
            mgr.boss_flow = enabled_boss
            mgr.runners["X1"].boss_flow = enabled_boss

            with self.assertRaisesRegex(RuntimeError, "Chưa đủ dữ liệu nến đã đóng"):
                mgr.trigger_boss_manual("X1")

            quote_holder["quote"] = None
            with self.assertRaisesRegex(RuntimeError, "Chưa có giá bid/ask"):
                mgr.trigger_boss_manual("X1")

            quote_holder["quote"] = SimpleNamespace(symbol="XAUUSDc", bid=Decimal("0"), ask=Decimal("2500"), time_msc=1000)
            with self.assertRaisesRegex(RuntimeError, "không hợp lệ"):
                mgr.trigger_boss_manual("X1")

            quote_holder["quote"] = SimpleNamespace(
                symbol="XAUUSDc",
                bid=Decimal("2500.0"),
                ask=Decimal("2500.3"),
                time_msc=int(pd.Timestamp("2026-06-01T10:15:00Z").timestamp() * 1000),
            )
            x1 = mgr.runners["X1"]

            def _freq(tf: str) -> str:
                return f"{tf[:-1]}min" if tf.endswith("m") else tf

            x1._latest_closed_frames = {
                x1.config.macro_tf: _make_ohlcv_df("2026-05-20T00:00:00Z", 60, _freq(x1.config.macro_tf), 2500.0),
                x1.config.setup_tf: _make_ohlcv_df("2026-05-28T00:00:00Z", 80, _freq(x1.config.setup_tf), 2500.0),
                x1.config.trigger_tf: _make_ohlcv_df("2026-06-01T02:00:00Z", 80, _freq(x1.config.trigger_tf), 2500.0),
            }
            full_boss = SimpleNamespace(is_enabled=lambda: True, enqueue_entry=lambda _e: False)
            mgr.boss_flow = full_boss
            x1.boss_flow = full_boss
            with self.assertRaisesRegex(OverflowError, "đầy"):
                mgr.trigger_boss_manual("X1")

    def test_enriched_payload_pois_micro_session_schedule_intermarket_and_pit_positioning(self) -> None:
        from app.boss_flow import fetch_binance_derivatives_positioning, resolve_micro_tf

        self.assertIsNone(resolve_micro_tf("1m"))
        self.assertEqual(resolve_micro_tf("5m"), "1m")
        self.assertEqual(resolve_micro_tf("15m"), "5m")
        self.assertEqual(resolve_micro_tf("1h"), "15m")

        as_of = pd.Timestamp("2026-06-01T10:17:00Z")
        htf_df = _make_ohlcv_df("2026-05-22T00:00:00Z", 65, "4h", 2500.0)
        mtf_df = _make_ohlcv_df("2026-05-29T00:00:00Z", 85, "1h", 2500.0)
        ltf_df = _make_ohlcv_df("2026-05-31T18:00:00Z", 70, "15min", 2500.0)
        micro_df = _make_ohlcv_df("2026-06-01T00:00:00Z", 130, "5min", 2500.0)

        mtf_df.loc[40, ["open", "high", "low", "close"]] = [2501.0, 2501.5, 2498.0, 2498.5]
        mtf_df.loc[41, ["open", "high", "low", "close"]] = [2498.5, 2508.0, 2498.2, 2507.5]
        mtf_df.loc[42, ["open", "high", "low", "close"]] = [2507.5, 2512.0, 2504.0, 2511.0]

        eur_df = _make_ohlcv_df("2026-05-29T00:00:00Z", 85, "1h", 1.0800)
        gbp_df = _make_ohlcv_df("2026-05-29T00:00:00Z", 85, "1h", 1.2700)
        for k in range(len(mtf_df)):
            if mtf_df.iloc[k]["datetime"] <= as_of - pd.Timedelta(hours=1):
                last_k = k
        mtf_df.loc[last_k - 5, "low"] = 2490.0
        mtf_df.loc[last_k, "low"] = 2480.0
        eur_df.loc[last_k - 6, "low"] = -3.0
        for j in range(last_k - 3, last_k + 1):
            eur_df.loc[j, "low"] = 0.8
        eur_df.loc[last_k, "close"] = float(eur_df.loc[last_k - 3, "close"]) + 3.0
        gbp_df.loc[last_k, "close"] = float(gbp_df.loc[last_k - 3, "close"]) + 3.2

        fake_map = {
            "generated_at": "2026-06-01T10:00:00+00:00",
            "news_blackout_windows": [
                {
                    "title": "USD Past Release",
                    "currencies": ["USD"],
                    "start_utc": "2026-06-01T08:30:00+00:00",
                    "enabled": True,
                },
                {
                    "title": "USD ISM Upcoming",
                    "currencies": ["USD"],
                    "start_utc": "2026-06-01T12:00:00+00:00",
                    "impact": "high",
                    "enabled": True,
                },
                {
                    "title": "USD Far Future",
                    "currencies": ["USD"],
                    "start_utc": "2026-06-01T20:00:00+00:00",
                    "enabled": True,
                },
            ],
            "thin_liquidity_windows": [
                {
                    "title": "USD Holiday Thin",
                    "currencies": ["USD", "XAU"],
                    "start_utc": "2026-06-01T00:00:00+00:00",
                    "end_utc": "2026-06-01T23:59:59+00:00",
                    "enabled": True,
                }
            ],
            "symbols": {
                "XAUUSDc": {
                    "avoid_zones": [{"lower": 2499.0, "upper": 2501.0, "reason": "3H EQ chop"}],
                    "regime_volatility": {"regime_scale": 1.15},
                }
            },
        }

        with tempfile.TemporaryDirectory() as tmp:
            d_dir = Path(tmp)
            cot_payload = {
                "contracts": {
                    "XAU": [
                        {
                            "report_date": "2026-05-26",
                            "release_time_utc": "2026-05-29T19:30:00+00:00",
                            "noncomm_net": 185000.0,
                            "noncomm_net_pct_oi": 31.4,
                            "open_interest": 589000.0,
                        },
                        {
                            "report_date": "2026-06-02",
                            "release_time_utc": "2026-06-05T19:30:00+00:00",
                            "noncomm_net": -99999.0,
                            "noncomm_net_pct_oi": -40.0,
                            "open_interest": 500000.0,
                        },
                    ]
                }
            }
            (d_dir / "cot_positioning.json").write_text(json.dumps(cot_payload), encoding="utf-8")

            with patch("app.liquidity_context.load_liquidity_map", return_value=fake_map):
                payload = build_signal_review_payload(
                    signal_id="X5:ctx-1",
                    mode="paper",
                    as_of=as_of,
                    symbol="XAUUSDc",
                    bid=2499.8,
                    ask=2500.2,
                    htf_tf="4h",
                    mtf_tf="1h",
                    ltf_tf="15m",
                    htf_df=htf_df,
                    mtf_df=mtf_df,
                    ltf_df=ltf_df,
                    micro_df=micro_df,
                    peer_frames={"EURUSDc": eur_df, "GBPUSDc": gbp_df},
                    open_boss_positions=[{"symbol": "EURUSDc", "side": "buy", "entry_price": 1.08}],
                    data_dir=d_dir,
                )

        self.assertIn("micro", payload["timeframes"])
        self.assertEqual(payload["timeframes"]["micro"]["tf"], "5m")
        for c in payload["timeframes"]["micro"]["candles"]:
            self.assertLessEqual(pd.Timestamp(c[0]), as_of)
        self.assertIn("structure", payload["timeframes"]["micro"])

        self.assertIsNotNone(payload["market_context"]["trend_origin"])
        self.assertIsNotNone(payload["market_context"]["ltf_rvol_20"])
        self.assertIsNotNone(payload["market_context"]["ltf_last_bar_anatomy"])

        self.assertIn(payload["dealing_range"]["price_zone"], ("discount", "equilibrium", "premium"))
        self.assertEqual(len(payload["dealing_range"]["avoid_zones"]), 1)
        self.assertEqual(payload["dealing_range"]["regime_volatility"]["regime_scale"], 1.15)
        self.assertIsInstance(payload["poi_zones"], list)
        self.assertGreater(len(payload["poi_zones"]), 0)

        sess = payload["session_context"]
        self.assertEqual(sess["active_session"], "LONDON_MIDDAY")
        self.assertIsNotNone(sess["day_open_utc"])
        self.assertIsNotNone(sess["asia_high"])
        self.assertIsNotNone(sess["asia_low"])

        self.assertEqual([n["title"] for n in payload["news"]], ["USD Past Release"])
        sched = payload["macro_schedule"]
        self.assertEqual([u["title"] for u in sched["upcoming_events"]], ["USD ISM Upcoming"])
        self.assertAlmostEqual(sched["upcoming_events"][0]["minutes_until"], 103.0, places=1)
        self.assertEqual(len(sched["active_thin_liquidity"]), 1)

        inter = payload["intermarket"]
        self.assertEqual(inter["usd_basket_bias"], "weak_usd")
        self.assertTrue(inter["smt_divergence"]["detected"])
        self.assertEqual(inter["smt_divergence"]["kind"], "bullish_smt")

        cot = payload["positioning"]["cot_weekly"]
        self.assertIsNotNone(cot)
        self.assertEqual(cot["report_date"], "2026-05-26")
        self.assertEqual(cot["crowded_state"], "crowded_long")

        exec_ctx = payload["execution_context"]
        self.assertGreater(exec_ctx["spread_to_ltf_atr_pct"], 0.0)
        self.assertAlmostEqual(exec_ctx["ltf_bar_elapsed_ratio"], 2.0 / 15.0, places=2)
        self.assertEqual(len(exec_ctx["open_boss_positions"]), 1)

        as_of_ms = int(as_of.timestamp() * 1000)

        def _fake_http(url: str, *, timeout_sec: float = 2.5):
            if "openInterestHist" in url:
                return [
                    {"timestamp": as_of_ms - 900_000, "sumOpenInterestValue": "1000000000"},
                    {"timestamp": as_of_ms - 300_000, "sumOpenInterestValue": "1020000000"},
                    {"timestamp": as_of_ms - 60_000, "sumOpenInterestValue": "1050000000"},
                    {"timestamp": as_of_ms + 60_000, "sumOpenInterestValue": "9999999999"},
                ]
            if "fundingRate" in url:
                return [
                    {"fundingTime": as_of_ms - 300_000, "fundingRate": "0.000125"},
                    {"fundingTime": as_of_ms + 300_000, "fundingRate": "-0.009999"},
                ]
            if "takerlongshortRatio" in url:
                return [{"timestamp": as_of_ms - 60_000, "buySellRatio": "1.24"}]
            if "globalLongShortAccountRatio" in url:
                return [{"timestamp": as_of_ms - 60_000, "longShortRatio": "0.88"}]
            return {}

        with patch("app.boss_flow._http_get_json", side_effect=_fake_http):
            b_pos = fetch_binance_derivatives_positioning("BTCUSDc", as_of)
        self.assertIsNotNone(b_pos)
        assert b_pos is not None
        self.assertEqual(b_pos["open_interest"], 1050000000.0)
        self.assertAlmostEqual(b_pos["oi_change_pct"], 5.0, places=2)
        self.assertEqual(b_pos["funding_rate"], 0.000125)
        self.assertEqual(b_pos["taker_buy_sell_ratio"], 1.24)
        self.assertEqual(b_pos["long_short_account_ratio"], 0.88)

    def test_watch_plan_zone_wakeup_memory_and_body_close_invalidation(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            data_dir = root / "data"
            prompt_file = root / "prompts" / "AI_Signal_Review.md"
            prompt_file.parent.mkdir(parents=True, exist_ok=True)
            prompt_file.write_text("# Prompt", encoding="utf-8")

            ltf_t0 = _make_ohlcv_df("2026-06-01T08:00:00Z", 27, "5min", 2505.0)
            mtf_df = _make_ohlcv_df("2026-05-30T00:00:00Z", 40, "1h", 2500.0)
            htf_df = _make_ohlcv_df("2026-05-25T00:00:00Z", 40, "4h", 2500.0)

            init_payload = build_signal_review_payload(
                signal_id="W1:init",
                mode="paper",
                as_of=pd.Timestamp("2026-06-01T10:15:00Z"),
                symbol="XAUUSDc",
                bid=2505.0,
                ask=2505.3,
                htf_df=htf_df,
                mtf_df=mtf_df,
                ltf_df=ltf_t0,
            )

            seen_Followup: list[dict[str, object]] = []
            responses = [
                {
                    "signal_id": "W1:init",
                    "archetype": "TREND_PULLBACK",
                    "decision": "WAIT_SETUP",
                    "total_score": 68,
                    "setup": None,
                    "watch_plan": {
                        "archetype": "TREND_PULLBACK",
                        "expected_side": "long",
                        "ideal_entry_zone": [2496.0, 2498.5],
                        "invalidation_price": 2494.0,
                        "target_price": 2512.0,
                        "trigger_condition": "Đợi hồi về OB [2496.0-2498.5].",
                    },
                },
                {
                    "signal_id": "W1:follow",
                    "archetype": "TREND_PULLBACK",
                    "decision": "NO_SETUP",
                    "total_score": 40,
                    "setup": None,
                    "watch_plan": None,
                },
            ]

            def _fake_runner(p, **_kw):
                seen_Followup.append(p)
                return responses.pop(0)

            boss = BossFlowManager(
                settings=Settings(),
                root_dir=root,
                data_dir=data_dir,
                prompt_path=prompt_file,
                runner=_fake_runner,
            )
            boss.update_config(notify_telegram=False, watch_wait_bars=4, enable_external_positioning=False)
            rec = boss.process_event({"flow_id": "X5", "payload": init_payload})
            self.assertIsNotNone(rec["watch_plan"])
            self.assertEqual(rec["side"], "long")
            self.assertIn("xauusdc", boss.status()["watch_plans"])

            ltf_t1 = _make_ohlcv_df("2026-06-01T08:05:00Z", 27, "5min", 2505.0)
            ltf_t1.loc[ltf_t1.index[-1], ["open", "high", "low", "close"]] = [2500.0, 2500.5, 2497.2, 2498.1]
            boss.market_data = SimpleNamespace(
                get_closed_frames=lambda _sym: {"4h": htf_df, "1h": mtf_df, "5m": ltf_t1},
                get_latest_quote=lambda _sym: None,
            )
            enqueued: list[dict[str, object]] = []
            q_touch = SimpleNamespace(
                symbol="XAUUSDc",
                bid=Decimal("2498.0"),
                ask=Decimal("2498.3"),
                time_msc=int(pd.Timestamp("2026-06-01T10:20:00Z").timestamp() * 1000),
            )
            with patch("app.boss_flow._collect_liquidity_context", return_value={"pools": [], "recent_reactions": []}), patch.object(
                boss, "enqueue_entry", side_effect=lambda ev: enqueued.append(ev) or True
            ):
                boss._evaluate_wait_watch_on_tick(q_touch)

            self.assertEqual(len(enqueued), 1)
            w_payload = enqueued[0]["payload"]
            prev_wp = w_payload["execution_context"]["previous_watch_plan"]
            self.assertIsNotNone(prev_wp)
            self.assertEqual(prev_wp["ideal_entry_zone"], [2496.0, 2498.5])

            boss._watch_list["xauusdc"] = {
                "flow_id": "X5",
                "remaining_bars": 3,
                "ltf_tf": "5m",
                "mtf_tf": "1h",
                "htf_tf": "4h",
                "last_ltf_close_iso": "2026-06-01T10:20:00+00:00",
                "mode": "paper",
                "min_net_rr": 1.5,
                "watch_plan": {
                    "expected_side": "long",
                    "ideal_entry_zone": [2496.0, 2498.5],
                    "invalidation_price": 2494.0,
                },
            }
            ltf_inv = _make_ohlcv_df("2026-06-01T08:10:00Z", 27, "5min", 2505.0)
            ltf_inv.loc[ltf_inv.index[-1], ["open", "high", "low", "close"]] = [2496.5, 2497.0, 2492.5, 2493.2]
            boss.market_data = SimpleNamespace(
                get_closed_frames=lambda _sym: {"4h": htf_df, "1h": mtf_df, "5m": ltf_inv},
                get_latest_quote=lambda _sym: None,
            )
            enqueued_inv: list[dict[str, object]] = []
            q_inv = SimpleNamespace(
                symbol="XAUUSDc",
                bid=Decimal("2493.0"),
                ask=Decimal("2493.3"),
                time_msc=int(pd.Timestamp("2026-06-01T10:25:00Z").timestamp() * 1000),
            )
            with patch.object(boss, "enqueue_entry", side_effect=lambda ev: enqueued_inv.append(ev) or True):
                boss._evaluate_wait_watch_on_tick(q_inv)
            self.assertEqual(len(enqueued_inv), 0)
            self.assertNotIn("xauusdc", boss._watch_list)

    def test_two_layer_watch_runtime_auto_manager_frames_and_micro_early_wakeup(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            data_dir = root / "data"
            prompt_file = root / "prompts" / "AI_Signal_Review.md"
            prompt_file.parent.mkdir(parents=True, exist_ok=True)
            prompt_file.write_text("# Prompt", encoding="utf-8")

            htf_df = _make_ohlcv_df("2026-05-25T00:00:00Z", 50, "4h", 2500.0)
            mtf_df = _make_ohlcv_df("2026-05-30T00:00:00Z", 60, "1h", 2500.0)
            ltf_15m = _make_ohlcv_df("2026-06-01T00:00:00Z", 41, "15min", 2505.0)
            micro_5m_t0 = _make_ohlcv_df("2026-06-01T06:00:00Z", 51, "5min", 2505.0)

            as_of_init = pd.Timestamp("2026-06-01T10:15:05Z")
            init_payload = build_signal_review_payload(
                signal_id="X5:2layer-init",
                mode="paper",
                as_of=as_of_init,
                symbol="XAUUSDc",
                bid=2504.0,
                ask=2504.3,
                htf_tf="4h",
                mtf_tf="1h",
                ltf_tf="15m",
                htf_df=htf_df,
                mtf_df=mtf_df,
                ltf_df=ltf_15m,
                micro_df=micro_5m_t0,
            )

            boss = BossFlowManager(
                settings=Settings(),
                root_dir=root,
                data_dir=data_dir,
                prompt_path=prompt_file,
                runner=lambda p, **_kw: {
                    "signal_id": p["signal_id"],
                    "archetype": "TREND_PULLBACK",
                    "decision": "WAIT_SETUP",
                    "total_score": 71,
                    "setup": None,
                    "watch_plan": {
                        "archetype": "TREND_PULLBACK",
                        "expected_side": "long",
                        "ideal_entry_zone": [2497.0, 2499.0],
                        "invalidation_price": 2495.0,
                        "target_price": 2512.0,
                        "trigger_condition": "Đợi nến 5m rút chân tại [2497.0-2499.0].",
                    },
                },
            )
            boss.update_config(notify_telegram=False, watch_wait_bars=4, enable_external_positioning=False)

            boss.market_data = SimpleNamespace(connected=True, get_latest_quote=lambda _s: None)
            engine_frames: dict[str, pd.DataFrame] = {
                "4h": htf_df,
                "1h": mtf_df,
                "15min": ltf_15m,
                "5min": micro_5m_t0,
            }
            fake_auto_mgr = SimpleNamespace(
                get_engine=lambda sym: SimpleNamespace(_frames=engine_frames) if sym.upper().startswith("XAU") else None
            )
            boss.bind_runtime_sources(auto_manager=fake_auto_mgr)

            boss.process_event({"flow_id": "X5", "payload": init_payload})
            st_plans = boss.status()["watch_plans"]
            self.assertIn("xauusdc", st_plans)
            self.assertEqual(st_plans["xauusdc"]["ltf_tf"], "15m")
            self.assertEqual(st_plans["xauusdc"]["micro_tf"], "5m")
            self.assertEqual(st_plans["xauusdc"]["remaining_bars"], 4)

            enqueued: list[dict[str, object]] = []
            with patch.object(boss, "enqueue_entry", side_effect=lambda ev: enqueued.append(ev) or True):
                micro_knife = _make_ohlcv_df("2026-06-01T06:00:00Z", 52, "5min", 2505.0)
                micro_knife.loc[micro_knife.index[-1], ["open", "high", "low", "close"]] = [2501.0, 2501.2, 2497.4, 2497.45]
                engine_frames["5min"] = micro_knife
                q_1020 = SimpleNamespace(
                    symbol="XAUUSDc",
                    bid=Decimal("2497.4"),
                    ask=Decimal("2497.7"),
                    time_msc=int(pd.Timestamp("2026-06-01T10:20:02Z").timestamp() * 1000),
                )
                boss._evaluate_wait_watch_on_tick(q_1020)
                self.assertEqual(len(enqueued), 0)
                self.assertEqual(boss._watch_list["xauusdc"]["remaining_bars"], 4)

                micro_reject = _make_ohlcv_df("2026-06-01T06:00:00Z", 53, "5min", 2505.0)
                micro_reject.loc[micro_reject.index[-1], ["open", "high", "low", "close"]] = [2497.5, 2499.4, 2496.6, 2499.1]
                engine_frames["5min"] = micro_reject
                q_1025 = SimpleNamespace(
                    symbol="XAUUSDc",
                    bid=Decimal("2499.0"),
                    ask=Decimal("2499.3"),
                    time_msc=int(pd.Timestamp("2026-06-01T10:25:02Z").timestamp() * 1000),
                )
                boss._evaluate_wait_watch_on_tick(q_1025)

            self.assertEqual(len(enqueued), 1)
            self.assertNotIn("xauusdc", boss._watch_list)
            self.assertEqual(enqueued[0]["flow_id"], "WATCH(X5)")
            w_p = enqueued[0]["payload"]
            self.assertEqual(w_p["notes"], "watch_wakeup:micro")
            self.assertEqual(w_p["execution_context"]["previous_watch_plan"]["ideal_entry_zone"], [2497.0, 2499.0])
            self.assertEqual(w_p["timeframes"]["micro"]["tf"], "5m")

            boss_short = BossFlowManager(
                settings=Settings(),
                root_dir=root,
                data_dir=data_dir,
                prompt_path=prompt_file,
                runner=lambda p, **_kw: {
                    "signal_id": p["signal_id"],
                    "archetype": "LIQUIDITY_SWEEP_REVERSAL",
                    "decision": "WAIT_SETUP",
                    "total_score": 69,
                    "setup": None,
                    "watch_plan": {
                        "archetype": "LIQUIDITY_SWEEP_REVERSAL",
                        "expected_side": "short",
                        "ideal_entry_zone": [2508.0, 2510.0],
                        "invalidation_price": 2512.0,
                        "target_price": 2496.0,
                        "trigger_condition": "Đợi nến 5m rút râu trên tại [2508.0-2510.0].",
                    },
                },
            )
            boss_short.update_config(notify_telegram=False, watch_wait_bars=3, enable_external_positioning=False)
            boss_short.market_data = SimpleNamespace(connected=True, get_latest_quote=lambda _s: None)
            engine_frames["5min"] = micro_5m_t0
            boss_short.bind_runtime_sources(auto_manager=fake_auto_mgr)
            boss_short.process_event({"flow_id": "X5", "payload": init_payload})

            enqueued_short: list[dict[str, object]] = []
            with patch.object(boss_short, "enqueue_entry", side_effect=lambda ev: enqueued_short.append(ev) or True):
                micro_bear_pin = _make_ohlcv_df("2026-06-01T06:00:00Z", 52, "5min", 2505.0)
                micro_bear_pin.loc[micro_bear_pin.index[-1], ["open", "high", "low", "close"]] = [2508.4, 2510.6, 2507.5, 2507.8]
                engine_frames["5min"] = micro_bear_pin
                q_s = SimpleNamespace(
                    symbol="XAUUSDc",
                    bid=Decimal("2507.8"),
                    ask=Decimal("2508.1"),
                    time_msc=int(pd.Timestamp("2026-06-01T10:20:03Z").timestamp() * 1000),
                )
                boss_short._evaluate_wait_watch_on_tick(q_s)
            self.assertEqual(len(enqueued_short), 1)
            self.assertEqual(enqueued_short[0]["payload"]["notes"], "watch_wakeup:micro")

    def test_auto_and_manual_triggers_with_non_empty_micro_df_and_error_visibility(self) -> None:
        from app.experimental_flows import FlowManager
        from app.market_data import MT5MarketDataService
        from app.ohlcv_store import ParquetOHLCVStore
        from app.paper_api import PaperTradingService
        from app.paper_store import PaperStore
        from app.smc_auto import SMCAutoEngine
        from app.smc_strategy import SMCZone

        class _StubMT5:
            def fetch_bars(self, *_args, **_kwargs):
                return []

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            data_dir = root / "data"
            ohlcv_dir = data_dir / "ohlcv"
            prompt_file = root / "prompts" / "AI_Signal_Review.md"
            prompt_file.parent.mkdir(parents=True, exist_ok=True)
            prompt_file.write_text("# Prompt", encoding="utf-8")

            as_of_ts = pd.Timestamp("2026-06-01T10:15:00Z")
            as_of_msc = int(as_of_ts.timestamp() * 1000)
            quote = SimpleNamespace(
                symbol="BTCUSDc",
                bid=Decimal("49288.00"),
                ask=Decimal("49289.26"),
                time_msc=as_of_msc,
                cursor=1,
            )

            cfg_db = data_dir / "paper_trading.sqlite3"
            store = PaperStore(cfg_db)
            store.initialize()
            settings = Settings(_env_file=None, paper_db_path=str(cfg_db), ohlcv_dir=str(ohlcv_dir))

            ohlcv_store = ParquetOHLCVStore(str(ohlcv_dir))
            for tf_name, freq, cnt in (
                ("1m", "1min", 220),
                ("1min", "1min", 220),
                ("3min", "3min", 180),
                ("5min", "5min", 180),
                ("9min", "9min", 160),
                ("15min", "15min", 140),
                ("1h", "1h", 120),
                ("4h", "4h", 90),
            ):
                ohlcv_store.save_frame(
                    tf_name,
                    "BTCUSDc",
                    _make_ohlcv_df("2026-05-20T00:00:00Z", cnt, freq, 49200.0),
                )

            fake_md = SimpleNamespace(
                connected=False,
                settings=settings,
                get_latest_quote=lambda sym: quote if sym.upper().startswith("BTC") else None,
                set_watchlist=lambda _syms: None,
            )

            received: list[tuple[str, dict[str, object]]] = []
            boss = BossFlowManager(
                settings=settings,
                root_dir=root,
                data_dir=data_dir,
                prompt_path=prompt_file,
                runner=lambda p, **_kw: (
                    received.append((str(p.get("signal_id")), p))
                    or {
                        "signal_id": p["signal_id"],
                        "decision": "NO_SETUP",
                        "total_score": 45,
                        "setup": None,
                    }
                ),
            )
            boss.update_config(notify_telegram=False, cooldown_seconds=300, enable_external_positioning=False)

            mgr = create_isolated_experimental_flow_manager(
                root, FlowManager, fake_md, settings, config_store=store, boss_flow=boss
            )
            boss.bind_runtime_sources(experimental_flows=mgr)

            b8 = mgr.runners["B8"]
            b8._latest_closed_frames = {
                "1h": ohlcv_store.load_frame("1h", "BTCUSDc"),
                "9min": ohlcv_store.load_frame("9min", "BTCUSDc"),
                "3min": ohlcv_store.load_frame("3min", "BTCUSDc"),
                "1min": ohlcv_store.load_frame("1min", "BTCUSDc"),
            }

            manual_res = mgr.trigger_boss_manual("B8")
            self.assertEqual(manual_res["status"], "queued")

            pos_b8 = SimpleNamespace(
                position_id="184742801",
                side="buy",
                entry_price=Decimal("49289.26"),
                stop_loss=Decimal("48956.15"),
                take_profit=Decimal("49745.09"),
            )
            zone_b8 = SMCZone(
                kind="sfp_sweep",
                side="buy",
                lower=Decimal("49200.0"),
                upper=Decimal("49280.0"),
                formed_at=pd.Timestamp("2026-06-01T10:12:00Z"),
            )
            b8._notify_boss_entry(
                pos=pos_b8,
                quote=quote,
                trig_df=b8._latest_closed_frames["3min"],
                setup_df=b8._latest_closed_frames["9min"],
                zone=zone_b8,
                use_live=True,
                origin_tag="auto_b8",
            )

            deadline = time.monotonic() + 5.0
            while time.monotonic() < deadline and boss.status()["processed_count"] < 2:
                time.sleep(0.05)
            self.assertEqual(boss.status()["processed_count"], 2)
            sig_ids = [sid for sid, _ in received]
            self.assertTrue(any(s.startswith("MANUAL:B8:") for s in sig_ids))
            self.assertIn("B8:184742801", sig_ids)
            b8_payload = next(p for s, p in received if s == "B8:184742801")
            self.assertIn("micro", b8_payload["timeframes"])
            self.assertTrue(len(b8_payload["timeframes"]["micro"]["candles"]) > 0)

            boss.update_config(cooldown_seconds=0)
            real_md = MT5MarketDataService(settings, _StubMT5())
            svc = PaperTradingService(store, real_md)
            eng = SMCAutoEngine(store, real_md, settings, svc, symbol="BTCUSDc", boss_flow=boss)
            eng._frames = {
                eng._macro_tf: ohlcv_store.load_frame("4h", "BTCUSDc"),
                eng._setup_tf: ohlcv_store.load_frame("1h", "BTCUSDc"),
                eng._trigger_tf: ohlcv_store.load_frame("15min", "BTCUSDc"),
            }
            pos_l1 = SimpleNamespace(position_id="184847407")
            eng._notify_boss_entry(
                position=pos_l1,
                quote=quote,
                flow_id="B1",
                origin="auto_b1",
                is_live=True,
                is_l2=False,
            )

            with patch.object(boss, "resolve_runtime_aux_context", side_effect=RuntimeError("aux broken")):
                b8._notify_boss_entry(
                    pos=SimpleNamespace(position_id="184999999"),
                    quote=quote,
                    trig_df=b8._latest_closed_frames["3min"],
                    setup_df=b8._latest_closed_frames["9min"],
                    zone=zone_b8,
                    use_live=True,
                    origin_tag="auto_b8",
                )

            deadline = time.monotonic() + 5.0
            while time.monotonic() < deadline and boss.status()["processed_count"] < 4:
                time.sleep(0.05)
            self.assertEqual(boss.status()["processed_count"], 4)

            with patch("app.boss_flow.build_signal_review_payload", side_effect=RuntimeError("payload boom")):
                b8._notify_boss_entry(
                    pos=SimpleNamespace(position_id="185000000"),
                    quote=quote,
                    trig_df=b8._latest_closed_frames["3min"],
                    setup_df=b8._latest_closed_frames["9min"],
                    zone=zone_b8,
                    use_live=True,
                    origin_tag="auto_b8",
                )
            st_after_err = boss.status()
            boss.stop()
            self.assertGreaterEqual(st_after_err["error_count"], 1)
            self.assertIn("payload boom", str(st_after_err["last_error"]))

    def test_inflight_tracking_dedup_cancel_and_late_fresh_snapshot(self) -> None:
        import threading

        from app.experimental_flows import FlowManager
        from app.ohlcv_store import ParquetOHLCVStore
        from app.paper_store import PaperStore

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            data_dir = root / "data"
            ohlcv_dir = data_dir / "ohlcv"
            prompt_file = root / "prompts" / "AI_Signal_Review.md"
            prompt_file.parent.mkdir(parents=True, exist_ok=True)
            prompt_file.write_text("# Prompt", encoding="utf-8")

            t0_ts = pd.Timestamp("2026-06-01T10:15:00Z")
            t0_msc = int(t0_ts.timestamp() * 1000)
            t1_ts = pd.Timestamp("2026-06-01T10:21:00Z")
            t1_msc = int(t1_ts.timestamp() * 1000)

            quote_box: dict[str, object] = {
                "quote": SimpleNamespace(
                    symbol="BTCUSDc",
                    bid=Decimal("49200.00"),
                    ask=Decimal("49201.20"),
                    time_msc=t0_msc,
                    cursor=1,
                )
            }

            cfg_db = data_dir / "paper_trading.sqlite3"
            store = PaperStore(cfg_db)
            store.initialize()
            settings = Settings(_env_file=None, paper_db_path=str(cfg_db), ohlcv_dir=str(ohlcv_dir))

            ohlcv_store = ParquetOHLCVStore(str(ohlcv_dir))
            for tf_name, freq, cnt in (
                ("1m", "1min", 240),
                ("1min", "1min", 240),
                ("3min", "3min", 200),
                ("5min", "5min", 200),
                ("9min", "9min", 180),
                ("15min", "15min", 160),
                ("1h", "1h", 140),
                ("4h", "4h", 100),
            ):
                ohlcv_store.save_frame(
                    tf_name,
                    "BTCUSDc",
                    _make_ohlcv_df("2026-05-20T00:00:00Z", cnt, freq, 49200.0),
                )

            fake_md = SimpleNamespace(
                connected=False,
                settings=settings,
                get_latest_quote=lambda sym: quote_box["quote"] if sym.upper().startswith("BTC") else None,
                set_watchlist=lambda _syms: None,
            )

            b1_started = threading.Event()
            release_b1 = threading.Event()
            seen_payloads: list[dict[str, object]] = []

            def _controlled_runner(p, **_kw):
                seen_payloads.append(p)
                if str(p.get("signal_id") or "").startswith("MANUAL:B1:"):
                    b1_started.set()
                    release_b1.wait(timeout=5.0)
                return {
                    "signal_id": p["signal_id"],
                    "decision": "NO_SETUP",
                    "total_score": 40,
                    "setup": None,
                }

            boss = BossFlowManager(
                settings=settings,
                market_data=fake_md,
                root_dir=root,
                data_dir=data_dir,
                prompt_path=prompt_file,
                runner=_controlled_runner,
            )
            boss.update_config(notify_telegram=False, cooldown_seconds=300, enable_external_positioning=False)
            mgr = create_isolated_experimental_flow_manager(
                root, FlowManager, fake_md, settings, config_store=store, boss_flow=boss
            )
            boss.bind_runtime_sources(experimental_flows=mgr)

            for fid_k in ("B1", "B8", "B4"):
                r_obj = mgr.runners[fid_k]
                r_obj._latest_closed_frames = {
                    r_obj.config.macro_tf: ohlcv_store.load_frame(r_obj.config.macro_tf, "BTCUSDc"),
                    r_obj.config.setup_tf: ohlcv_store.load_frame(r_obj.config.setup_tf, "BTCUSDc"),
                    r_obj.config.trigger_tf: ohlcv_store.load_frame(r_obj.config.trigger_tf, "BTCUSDc"),
                }

            res_b1_first = mgr.trigger_boss_manual("B1")
            self.assertEqual(res_b1_first["status"], "queued")
            self.assertTrue(b1_started.wait(timeout=3.0))

            res_b1_dup = mgr.trigger_boss_manual("B1")
            self.assertEqual(res_b1_dup["status"], "already_inflight")
            self.assertEqual(res_b1_dup["inflight_state"], "running")

            res_b8_first = mgr.trigger_boss_manual("B8")
            self.assertEqual(res_b8_first["status"], "queued")

            res_b8_dup = mgr.trigger_boss_manual("B8")
            self.assertEqual(res_b8_dup["status"], "already_inflight")
            self.assertEqual(res_b8_dup["inflight_state"], "queued")
            self.assertEqual(res_b8_dup["job"]["position"], 1)

            st_mid = boss.status()
            self.assertIsNotNone(st_mid["active_job"])
            self.assertEqual(st_mid["active_job"]["origin_flow_id"], "B1")
            self.assertEqual(len(st_mid["pending_jobs"]), 1)
            self.assertEqual(st_mid["pending_jobs"][0]["origin_flow_id"], "B8")

            act_id = st_mid["active_job"]["job_id"]
            b8_job_id = st_mid["pending_jobs"][0]["job_id"]

            cancel_running = boss.cancel_pending_job(act_id)
            self.assertFalse(cancel_running["ok"])
            self.assertEqual(cancel_running["reason"], "already_running")

            cancel_b8 = boss.cancel_pending_job(b8_job_id)
            self.assertTrue(cancel_b8["ok"])
            self.assertEqual(len(boss.status()["pending_jobs"]), 0)

            cancel_missing = boss.cancel_pending_job("non-existent-id")
            self.assertFalse(cancel_missing["ok"])
            self.assertEqual(cancel_missing["reason"], "not_found")

            b4_old_payload = build_signal_review_payload(
                signal_id=f"MANUAL:B4:{t0_msc}",
                mode="live",
                as_of=t0_msc,
                symbol="BTCUSDc",
                bid=49200.00,
                ask=49201.20,
                htf_tf=mgr.runners["B4"].config.macro_tf,
                mtf_tf=mgr.runners["B4"].config.setup_tf,
                ltf_tf=mgr.runners["B4"].config.trigger_tf,
                htf_df=mgr.runners["B4"]._latest_closed_frames[mgr.runners["B4"].config.macro_tf],
                mtf_df=mgr.runners["B4"]._latest_closed_frames[mgr.runners["B4"].config.setup_tf],
                ltf_df=mgr.runners["B4"]._latest_closed_frames[mgr.runners["B4"].config.trigger_tf],
                notes="manual_trigger_from_flow:B4",
            )
            boss.enqueue_entry(
                {
                    "flow_id": "MANUAL(B4)",
                    "origin_flow_id": "B4",
                    "trigger_source": "manual",
                    "bypass_cooldown": True,
                    "allow_late_refresh": True,
                    "raw_timeframes": {
                        "htf": mgr.runners["B4"].config.macro_tf,
                        "mtf": mgr.runners["B4"].config.setup_tf,
                        "ltf": mgr.runners["B4"].config.trigger_tf,
                    },
                    "payload": b4_old_payload,
                }
            )
            for q_ev in list(boss._queue.queue):
                if isinstance(q_ev, dict) and q_ev.get("origin_flow_id") == "B4":
                    q_ev["_queued_mono"] = time.monotonic() - 15.0

            quote_box["quote"] = SimpleNamespace(
                symbol="BTCUSDc",
                bid=Decimal("49650.00"),
                ask=Decimal("49651.50"),
                time_msc=t1_msc,
                cursor=2,
            )

            release_b1.set()
            deadline = time.monotonic() + 5.0
            while time.monotonic() < deadline and boss.status()["processed_count"] < 2:
                time.sleep(0.05)
            boss.stop()

            self.assertEqual(boss.status()["processed_count"], 2)
            self.assertIsNone(boss.status()["active_job"])
            seen_ids = [str(p.get("signal_id")) for p in seen_payloads]
            self.assertFalse(any(s.startswith("MANUAL:B8:") for s in seen_ids))
            b4_delivered = next(p for p in seen_payloads if str(p.get("signal_id")).startswith("MANUAL:B4:"))
            self.assertEqual(b4_delivered["current_price"]["bid"], 49650.0)
            self.assertEqual(b4_delivered["current_price"]["ask"], 49651.5)
            self.assertEqual(pd.Timestamp(b4_delivered["as_of"]), t1_ts)
            self.assertIn("late_refresh_after_", b4_delivered["notes"])

    def test_parallel_workers_run_different_symbols_concurrently_and_serialize_same_symbol(self) -> None:
        import threading

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            data_dir = root / "data"
            prompt_file = root / "prompts" / "AI_Signal_Review.md"
            prompt_file.parent.mkdir(parents=True, exist_ok=True)
            prompt_file.write_text("# Prompt", encoding="utf-8")

            xau_started = threading.Event()
            gbp_started = threading.Event()
            release_both = threading.Event()
            overlap_same_symbol = {"detected": False}
            in_runner_by_sym: dict[str, int] = {}
            guard = threading.Lock()

            def _runner(payload, **_kw):
                sym = str(payload.get("symbol") or "")
                sig_id = str(payload.get("signal_id") or "")
                with guard:
                    in_runner_by_sym[sym] = in_runner_by_sym.get(sym, 0) + 1
                    if in_runner_by_sym[sym] > 1:
                        overlap_same_symbol["detected"] = True
                try:
                    if sig_id == "SIG-XAU-1":
                        xau_started.set()
                        release_both.wait(timeout=5.0)
                    elif sig_id == "SIG-GBP-1":
                        gbp_started.set()
                        release_both.wait(timeout=5.0)
                    return {
                        "signal_id": sig_id,
                        "decision": "NO_SETUP",
                        "total_score": 40,
                        "setup": None,
                    }
                finally:
                    with guard:
                        in_runner_by_sym[sym] = max(0, in_runner_by_sym.get(sym, 1) - 1)

            boss = BossFlowManager(
                root_dir=root,
                data_dir=data_dir,
                prompt_path=prompt_file,
                runner=_runner,
            )
            boss.update_config(notify_telegram=False, cooldown_seconds=0, max_workers=3)

            def _ev(sig_id: str, fid: str, sym: str) -> dict[str, object]:
                return {
                    "flow_id": fid,
                    "origin_flow_id": fid,
                    "bypass_cooldown": True,
                    "payload": {
                        "signal_id": sig_id,
                        "mode": "paper",
                        "as_of": "2026-06-01T10:15:00+00:00",
                        "symbol": sym,
                        "current_price": {"bid": 100.0, "ask": 100.1, "mid": 100.05, "round_trip_cost": 0.1},
                        "timeframes": {},
                    },
                }

            self.assertTrue(boss.enqueue_entry(_ev("SIG-XAU-1", "X1", "XAUUSDc")))
            self.assertTrue(boss.enqueue_entry(_ev("SIG-XAU-2", "X5", "XAUUSDc")))
            self.assertTrue(boss.enqueue_entry(_ev("SIG-GBP-1", "G1", "GBPUSDc")))

            self.assertTrue(xau_started.wait(timeout=3.0))
            self.assertTrue(gbp_started.wait(timeout=3.0))

            st_mid = boss.status()
            self.assertEqual(st_mid["max_workers"], 3)
            self.assertEqual(len(st_mid["active_jobs"]), 2)
            self.assertIsNotNone(st_mid["active_job"])
            active_syms = {j["symbol"] for j in st_mid["active_jobs"]}
            self.assertEqual(active_syms, {"XAUUSDc", "GBPUSDc"})
            self.assertEqual(len(st_mid["pending_jobs"]), 1)
            self.assertEqual(st_mid["pending_jobs"][0]["signal_id"], "SIG-XAU-2")

            release_both.set()
            deadline = time.monotonic() + 5.0
            while time.monotonic() < deadline and boss.status()["processed_count"] < 3:
                time.sleep(0.05)
            boss.stop()

            self.assertFalse(overlap_same_symbol["detected"])
            st_end = boss.status()
            self.assertEqual(st_end["processed_count"], 3)
            self.assertEqual(len(st_end["active_jobs"]), 0)
            self.assertIsNone(st_end["active_job"])

    def test_refresh_cftc_cot_cache_if_stale_and_is_live_mode(self) -> None:
        from app.boss_flow import refresh_cftc_cot_cache_if_stale

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            data_dir = root / "data"
            data_dir.mkdir(parents=True, exist_ok=True)
            cot_file = data_dir / "cot_positioning.json"
            fresh_iso = pd.Timestamp.now(tz="UTC").isoformat()
            cot_file.write_text(
                json.dumps({"updated_at_utc": fresh_iso, "contracts": {"XAU": [{"report_date": "2026-05-26"}]}}),
                encoding="utf-8",
            )

            with patch("app.boss_flow.refresh_cftc_cot_cache") as mock_refresh:
                res_fresh = refresh_cftc_cot_cache_if_stale(data_dir=data_dir, max_age_hours=12.0)
                self.assertTrue(res_fresh["ok"])
                self.assertTrue(res_fresh["skipped"])
                mock_refresh.assert_not_called()

            stale_iso = (pd.Timestamp.now(tz="UTC") - pd.Timedelta(hours=24)).isoformat()
            cot_file.write_text(
                json.dumps({"updated_at_utc": stale_iso, "contracts": {"XAU": [{"report_date": "2026-05-26"}]}}),
                encoding="utf-8",
            )
            with patch(
                "app.boss_flow.refresh_cftc_cot_cache",
                return_value={"ok": True, "path": str(cot_file), "updated_contracts": ["XAU"], "errors": {}},
            ) as mock_refresh:
                res_stale = refresh_cftc_cot_cache_if_stale(data_dir=data_dir, max_age_hours=12.0)
                self.assertTrue(res_stale["ok"])
                self.assertFalse(res_stale.get("skipped", False))
                mock_refresh.assert_called_once()

            boss = BossFlowManager(root_dir=root, data_dir=data_dir)
            boss.update_config(enabled=True, live_mode=False)
            self.assertFalse(boss.is_live_mode())
            boss.update_config(enabled=True, live_mode=True)
            self.assertTrue(boss.is_live_mode())
            boss.update_config(enabled=False, live_mode=True)
            self.assertFalse(boss.is_live_mode())
            boss.stop()

    def test_1m_lookup_never_collides_with_1M_monthly_candles_on_windows(self) -> None:
        from app.ohlcv_store import ParquetOHLCVStore

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            data_dir = root / "data"
            ohlcv_dir = data_dir / "ohlcv"
            store = ParquetOHLCVStore(str(ohlcv_dir))

            monthly_df = pd.DataFrame(
                {
                    "datetime": pd.date_range("2024-01-01T00:00:00Z", periods=24, freq="MS"),
                    "open": [40000.0 + i * 1000.0 for i in range(24)],
                    "high": [45000.0 + i * 1000.0 for i in range(24)],
                    "low": [38000.0 + i * 1000.0 for i in range(24)],
                    "close": [42000.0 + i * 1000.0 for i in range(24)],
                    "tick_volume": [100000.0] * 24,
                }
            )
            m1_df = _make_ohlcv_df("2026-06-01T08:00:00Z", 120, "1min", 49200.0)

            store.save_frame("1M", "BTCUSDc", monthly_df)
            store.save_frame("1min", "BTCUSDc", m1_df)

            loaded_1m = store.load_frame("1m", "BTCUSDc")
            loaded_1M = store.load_frame("1M", "BTCUSDc")
            self.assertEqual(len(loaded_1m), len(m1_df))
            self.assertEqual(len(loaded_1M), len(monthly_df))
            self.assertLess(pd.to_datetime(loaded_1m["datetime"], utc=True).diff().dropna().median(), pd.Timedelta(minutes=5))
            self.assertGreater(pd.to_datetime(loaded_1M["datetime"], utc=True).diff().dropna().median(), pd.Timedelta(days=20))

            store.save_frame("1m", "BTCUSDc", m1_df.tail(80).reset_index(drop=True))
            self.assertEqual(len(store.load_frame("1M", "BTCUSDc")), len(monthly_df))
            self.assertEqual(len(store.load_frame("1m", "BTCUSDc")), 80)

            settings = Settings(_env_file=None, ohlcv_dir=str(ohlcv_dir))
            boss = BossFlowManager(settings=settings, root_dir=root, data_dir=data_dir)
            as_of_ts = pd.Timestamp("2026-06-01T10:05:00Z")
            resolved_1m = boss._lookup_symbol_frame("BTCUSDc", "1m", as_of_ts, allow_disk=True)
            self.assertFalse(resolved_1m.empty)
            self.assertLess(
                pd.to_datetime(resolved_1m["datetime"], utc=True).diff().dropna().median(),
                pd.Timedelta(minutes=5),
            )
            boss.stop()

    def test_run_signal_review_with_agy_effort_omission_and_custom_timeout(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            prompt_file = Path(tmp) / "AI_Signal_Review.md"
            prompt_file.write_text("# AI Signal Review", encoding="utf-8")
            captured: dict[str, object] = {}

            def _fake_run(cmd, input, capture_output, text, encoding, timeout, cwd=None):
                captured["cmd"] = cmd
                captured["timeout"] = timeout
                captured["cwd"] = cwd
                payload = {"signal_id": "s1", "decision": "NO_SETUP", "total_score": 40}
                ndjson = json.dumps({"event": "result", "result": {"status": "SUCCESS", "response": json.dumps(payload)}})
                return SimpleNamespace(returncode=0, stdout=ndjson, stderr="")

            with patch("app.boss_flow.shutil.which", return_value="agy.exe"), patch(
                "app.boss_flow.subprocess.run", side_effect=_fake_run
            ):
                res = run_signal_review_with_agy(
                    {"signal_id": "s1"},
                    prompt_path=prompt_file,
                    effort="",
                    timeout_seconds=120,
                )

            self.assertEqual(res["decision"], "NO_SETUP")
            cmd = list(captured["cmd"])
            self.assertEqual(cmd[cmd.index("--model") + 1], "gemini-4-neon")
            self.assertNotIn("--effort", cmd)
            self.assertEqual(cmd[cmd.index("--print-timeout") + 1], "120s")
            self.assertEqual(captured["timeout"], 135)
            self.assertIsNotNone(captured["cwd"])

    def test_boss_config_effort_timeout_elapsed_and_watch_symbol_dedup(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            data_dir = root / "data"
            prompt_file = root / "prompts" / "AI_Signal_Review.md"
            prompt_file.parent.mkdir(parents=True, exist_ok=True)
            prompt_file.write_text("# AI Signal Review", encoding="utf-8")

            seen_calls: list[dict[str, object]] = []

            def _runner(payload, *, prompt_path=None, model="", effort="", timeout_seconds=0):
                seen_calls.append({"model": model, "effort": effort, "timeout_seconds": timeout_seconds})
                if payload.get("signal_id") == "ERR-1":
                    raise ValueError("Lệnh 'agy' chạy quá thời gian (timeout 240s).")
                return {"signal_id": payload.get("signal_id"), "decision": "NO_SETUP", "total_score": 50}

            boss = BossFlowManager(
                root_dir=root,
                data_dir=data_dir,
                prompt_path=prompt_file,
                runner=_runner,
            )
            st_init = boss.status()
            self.assertEqual(st_init["model"], "gemini-4-neon")
            self.assertEqual(st_init["effort"], "medium")
            self.assertEqual(st_init["timeout_seconds"], 240)

            cfg = boss.update_config(
                notify_telegram=False,
                execute_entries=False,
                effort="low",
                timeout_seconds=300,
                cooldown_seconds=0,
            )
            self.assertEqual(cfg["effort"], "low")
            self.assertEqual(cfg["timeout_seconds"], 300)

            ok_rec = boss.process_event(
                {
                    "flow_id": "MANUAL(B7)",
                    "payload": {"signal_id": "OK-1", "symbol": "BTCUSDc", "mode": "paper"},
                }
            )
            self.assertEqual(ok_rec["status"], "ok")
            self.assertEqual(ok_rec["effort"], "low")
            self.assertIsInstance(ok_rec["elapsed_seconds"], float)
            self.assertEqual(seen_calls[-1], {"model": "gemini-4-neon", "effort": "low", "timeout_seconds": 300})

            err_rec = boss.process_event(
                {
                    "flow_id": "MANUAL(B11)",
                    "payload": {"signal_id": "ERR-1", "symbol": "BTCUSDc", "mode": "paper"},
                }
            )
            self.assertEqual(err_rec["status"], "error")
            self.assertEqual(err_rec["effort"], "low")
            self.assertIsInstance(err_rec["elapsed_seconds"], float)

            with patch.object(boss, "start", return_value=None):
                w1 = boss.enqueue_entry(
                    {
                        "flow_id": "WATCH(B7)",
                        "origin_flow_id": "B7",
                        "bypass_cooldown": True,
                        "payload": {"signal_id": "W-BTC-1", "symbol": "BTCUSDc", "mode": "paper"},
                    }
                )
                w2 = boss.enqueue_entry(
                    {
                        "flow_id": "WATCH(B9)",
                        "origin_flow_id": "B9",
                        "bypass_cooldown": True,
                        "payload": {"signal_id": "W-BTC-2", "symbol": "BTCUSDc", "mode": "paper"},
                    }
                )
                w3 = boss.enqueue_entry(
                    {
                        "flow_id": "WATCH(X5)",
                        "origin_flow_id": "X5",
                        "bypass_cooldown": True,
                        "payload": {"signal_id": "W-XAU-1", "symbol": "XAUUSDc", "mode": "paper"},
                    }
                )
                m1 = boss.enqueue_entry(
                    {
                        "flow_id": "MANUAL(B1)",
                        "origin_flow_id": "B1",
                        "trigger_source": "manual",
                        "bypass_cooldown": True,
                        "payload": {"signal_id": "M-BTC-1", "symbol": "BTCUSDc", "mode": "paper"},
                    }
                )
            self.assertTrue(w1)
            self.assertFalse(w2)
            self.assertTrue(w3)
            self.assertTrue(m1)
            self.assertGreaterEqual(boss.status()["deduped_count"], 1)
            boss.stop()

    def test_watch_ignores_plain_sideways_micro_bar_and_inherits_remaining_bars(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            data_dir = root / "data"
            prompt_file = root / "prompts" / "AI_Signal_Review.md"
            prompt_file.parent.mkdir(parents=True, exist_ok=True)
            prompt_file.write_text("# Prompt", encoding="utf-8")

            htf_df = _make_ohlcv_df("2026-05-25T00:00:00Z", 50, "4h", 2500.0)
            mtf_df = _make_ohlcv_df("2026-05-30T00:00:00Z", 60, "1h", 2500.0)
            ltf_15m = _make_ohlcv_df("2026-06-01T00:00:00Z", 41, "15min", 2505.0)
            micro_5m_t0 = _make_ohlcv_df("2026-06-01T06:00:00Z", 51, "5min", 2505.0)

            as_of_init = pd.Timestamp("2026-06-01T10:15:05Z")
            init_payload = build_signal_review_payload(
                signal_id="B9:init",
                mode="paper",
                as_of=as_of_init,
                symbol="BTCUSDc",
                bid=2504.0,
                ask=2504.3,
                htf_tf="4h",
                mtf_tf="1h",
                ltf_tf="15m",
                htf_df=htf_df,
                mtf_df=mtf_df,
                ltf_df=ltf_15m,
                micro_df=micro_5m_t0,
            )

            boss = BossFlowManager(
                settings=Settings(),
                root_dir=root,
                data_dir=data_dir,
                prompt_path=prompt_file,
                runner=lambda p, **_kw: {
                    "signal_id": p["signal_id"],
                    "archetype": "TREND_PULLBACK",
                    "decision": "WAIT_SETUP",
                    "total_score": 59,
                    "setup": None,
                    "watch_plan": {
                        "archetype": "TREND_PULLBACK",
                        "expected_side": "long",
                        "ideal_entry_zone": [2497.0, 2500.0],
                        "invalidation_price": 2495.0,
                        "target_price": 2512.0,
                        "trigger_condition": "Đợi rút chân hoặc BOS 5m.",
                    },
                },
            )
            boss.update_config(notify_telegram=False, watch_wait_bars=4, enable_external_positioning=False)
            boss.market_data = SimpleNamespace(connected=True, get_latest_quote=lambda _s: None)
            engine_frames: dict[str, pd.DataFrame] = {
                "4h": htf_df,
                "1h": mtf_df,
                "15min": ltf_15m,
                "5min": micro_5m_t0,
            }
            fake_auto_mgr = SimpleNamespace(
                get_engine=lambda sym: SimpleNamespace(_frames=engine_frames) if sym.upper().startswith("BTC") else None
            )
            boss.bind_runtime_sources(auto_manager=fake_auto_mgr)
            boss.process_event({"flow_id": "B9", "payload": init_payload})
            self.assertEqual(boss._watch_list["btcusdc"]["remaining_bars"], 4)

            enqueued: list[dict[str, object]] = []
            with patch.object(boss, "enqueue_entry", side_effect=lambda ev: enqueued.append(ev) or True):
                micro_plain_green = _make_ohlcv_df("2026-06-01T06:00:00Z", 52, "5min", 2505.0)
                micro_plain_green.loc[micro_plain_green.index[-1], ["open", "high", "low", "close"]] = [
                    2498.0,
                    2499.0,
                    2497.9,
                    2498.4,
                ]
                engine_frames["5min"] = micro_plain_green
                q_1020 = SimpleNamespace(
                    symbol="BTCUSDc",
                    bid=Decimal("2498.4"),
                    ask=Decimal("2498.7"),
                    time_msc=int(pd.Timestamp("2026-06-01T10:20:02Z").timestamp() * 1000),
                )
                boss._evaluate_wait_watch_on_tick(q_1020)
            self.assertEqual(len(enqueued), 0)
            self.assertIn("btcusdc", boss._watch_list)

            boss.process_event(
                {
                    "flow_id": "WATCH(B9)",
                    "origin_flow_id": "B9",
                    "watch_remaining_bars": 2,
                    "payload": init_payload,
                }
            )
            self.assertEqual(boss._watch_list["btcusdc"]["remaining_bars"], 2)

            boss._watch_list.pop("btcusdc", None)
            boss.process_event(
                {
                    "flow_id": "WATCH(B9)",
                    "origin_flow_id": "B9",
                    "watch_remaining_bars": 0,
                    "payload": init_payload,
                }
            )
            self.assertNotIn("btcusdc", boss._watch_list)
            boss.stop()

    def test_micro_tf_rejects_mismatched_monthly_and_fetches_fresh_1min_when_disk_stale(self) -> None:
        from app.ohlcv_store import ParquetOHLCVStore

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            data_dir = root / "data"
            ohlcv_dir = data_dir / "ohlcv"
            store = ParquetOHLCVStore(str(ohlcv_dir))

            monthly_df = pd.DataFrame(
                {
                    "datetime": pd.date_range("2024-01-01T00:00:00Z", periods=24, freq="MS"),
                    "open": [40000.0 + i * 1000.0 for i in range(24)],
                    "high": [45000.0 + i * 1000.0 for i in range(24)],
                    "low": [38000.0 + i * 1000.0 for i in range(24)],
                    "close": [42000.0 + i * 1000.0 for i in range(24)],
                    "tick_volume": [100000.0] * 24,
                }
            )
            ltf_df = _make_ohlcv_df("2026-06-01T08:00:00Z", 40, "5min", 49200.0)
            mtf_df = _make_ohlcv_df("2026-05-30T00:00:00Z", 40, "1h", 49200.0)
            htf_df = _make_ohlcv_df("2026-05-25T00:00:00Z", 40, "4h", 49200.0)

            payload_bad = build_signal_review_payload(
                signal_id="M1:bad",
                mode="paper",
                as_of=pd.Timestamp("2026-06-01T11:20:00Z"),
                symbol="BTCUSDc",
                bid=49200.0,
                ask=49205.0,
                htf_df=htf_df,
                mtf_df=mtf_df,
                ltf_df=ltf_df,
                micro_tf="1m",
                micro_df=monthly_df,
            )
            self.assertNotIn("micro", payload_bad["timeframes"])

            stale_1m = _make_ohlcv_df("2026-06-01T00:00:00Z", 60, "1min", 49100.0)
            fresh_1m = _make_ohlcv_df("2026-06-01T10:30:00Z", 50, "1min", 49210.0)
            store.save_frame("1min", "BTCUSDc", stale_1m)

            settings = Settings(_env_file=None, ohlcv_dir=str(ohlcv_dir))
            boss_offline = BossFlowManager(settings=settings, root_dir=root, data_dir=data_dir)
            as_of_ts = pd.Timestamp("2026-06-01T11:20:00Z")
            aux_offline = boss_offline.resolve_runtime_aux_context(
                "BTCUSDc",
                ltf_tf="5m",
                mtf_tf="1h",
                as_of=as_of_ts,
            )
            self.assertIsNone(aux_offline["micro_df"])
            boss_offline.stop()

            fetch_calls: list[tuple[str, str, int]] = []

            def _fake_fetch(sym: str, tf_name: str, count: int = 100) -> pd.DataFrame:
                fetch_calls.append((sym, tf_name, count))
                return fresh_1m

            boss_online = BossFlowManager(
                settings=settings,
                market_data=SimpleNamespace(connected=True, fetch_rates_sync=_fake_fetch),
                root_dir=root,
                data_dir=data_dir,
            )
            aux_online = boss_online.resolve_runtime_aux_context(
                "BTCUSDc",
                ltf_tf="5m",
                mtf_tf="1h",
                as_of=as_of_ts,
            )
            self.assertIsNotNone(aux_online["micro_df"])
            self.assertTrue(any(tf_arg == "1min" for _, tf_arg, _ in fetch_calls))
            self.assertEqual(
                pd.to_datetime(aux_online["micro_df"]["datetime"].iloc[-1], utc=True),
                pd.to_datetime(fresh_1m["datetime"].iloc[-1], utc=True),
            )
            boss_online.stop()

    def test_watch_ltf_zone_touch_ignores_adverse_body_and_wakes_on_rejection_both_sides(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            data_dir = root / "data"
            prompt_file = root / "prompts" / "AI_Signal_Review.md"
            prompt_file.parent.mkdir(parents=True, exist_ok=True)
            prompt_file.write_text("# Prompt", encoding="utf-8")

            mtf_df = _make_ohlcv_df("2026-05-30T00:00:00Z", 40, "1h", 2500.0)
            htf_df = _make_ohlcv_df("2026-05-25T00:00:00Z", 40, "4h", 2500.0)

            boss = BossFlowManager(
                settings=Settings(),
                root_dir=root,
                data_dir=data_dir,
                prompt_path=prompt_file,
            )
            boss.update_config(notify_telegram=False, watch_wait_bars=4, enable_external_positioning=False)

            boss._watch_list["xauusdc"] = {
                "flow_id": "X5",
                "remaining_bars": 4,
                "ltf_tf": "5m",
                "mtf_tf": "1h",
                "htf_tf": "4h",
                "last_ltf_close_iso": "2026-06-01T10:15:00+00:00",
                "mode": "paper",
                "min_net_rr": 1.5,
                "watch_plan": {
                    "expected_side": "short",
                    "ideal_entry_zone": [2500.0, 2503.0],
                    "invalidation_price": 2505.0,
                },
            }
            ltf_adverse_short = _make_ohlcv_df("2026-06-01T08:05:00Z", 27, "5min", 2498.0)
            ltf_adverse_short.loc[ltf_adverse_short.index[-1], ["open", "high", "low", "close"]] = [
                2498.0,
                2502.5,
                2497.8,
                2502.2,
            ]
            boss.market_data = SimpleNamespace(
                get_closed_frames=lambda _sym: {"4h": htf_df, "1h": mtf_df, "5m": ltf_adverse_short},
                get_latest_quote=lambda _sym: None,
            )
            enqueued: list[dict[str, object]] = []
            q1 = SimpleNamespace(
                symbol="XAUUSDc",
                bid=Decimal("2502.1"),
                ask=Decimal("2502.4"),
                time_msc=int(pd.Timestamp("2026-06-01T10:20:00Z").timestamp() * 1000),
            )
            with patch("app.boss_flow._collect_liquidity_context", return_value={"pools": [], "recent_reactions": []}), patch.object(
                boss, "enqueue_entry", side_effect=lambda ev: enqueued.append(ev) or True
            ):
                boss._evaluate_wait_watch_on_tick(q1)
            self.assertEqual(len(enqueued), 0)
            self.assertIn("xauusdc", boss._watch_list)

            ltf_confirm_short = _make_ohlcv_df("2026-06-01T08:10:00Z", 27, "5min", 2498.0)
            ltf_confirm_short.loc[ltf_confirm_short.index[-1], ["open", "high", "low", "close"]] = [
                2501.0,
                2503.0,
                2499.5,
                2500.2,
            ]
            boss.market_data = SimpleNamespace(
                get_closed_frames=lambda _sym: {"4h": htf_df, "1h": mtf_df, "5m": ltf_confirm_short},
                get_latest_quote=lambda _sym: None,
            )
            q2 = SimpleNamespace(
                symbol="XAUUSDc",
                bid=Decimal("2500.1"),
                ask=Decimal("2500.4"),
                time_msc=int(pd.Timestamp("2026-06-01T10:25:00Z").timestamp() * 1000),
            )
            with patch("app.boss_flow._collect_liquidity_context", return_value={"pools": [], "recent_reactions": []}), patch.object(
                boss, "enqueue_entry", side_effect=lambda ev: enqueued.append(ev) or True
            ):
                boss._evaluate_wait_watch_on_tick(q2)
            self.assertEqual(len(enqueued), 1)

            boss._watch_list["xauusdc"] = {
                "flow_id": "X5",
                "remaining_bars": 4,
                "ltf_tf": "5m",
                "mtf_tf": "1h",
                "htf_tf": "4h",
                "last_ltf_close_iso": "2026-06-01T10:25:00+00:00",
                "mode": "paper",
                "min_net_rr": 1.5,
                "watch_plan": {
                    "expected_side": "long",
                    "ideal_entry_zone": [2496.0, 2498.5],
                    "invalidation_price": 2494.0,
                },
            }
            ltf_adverse_long = _make_ohlcv_df("2026-06-01T08:15:00Z", 27, "5min", 2500.0)
            ltf_adverse_long.loc[ltf_adverse_long.index[-1], ["open", "high", "low", "close"]] = [
                2500.0,
                2500.2,
                2496.5,
                2496.8,
            ]
            boss.market_data = SimpleNamespace(
                get_closed_frames=lambda _sym: {"4h": htf_df, "1h": mtf_df, "5m": ltf_adverse_long},
                get_latest_quote=lambda _sym: None,
            )
            enqueued_long: list[dict[str, object]] = []
            q3 = SimpleNamespace(
                symbol="XAUUSDc",
                bid=Decimal("2496.7"),
                ask=Decimal("2497.0"),
                time_msc=int(pd.Timestamp("2026-06-01T10:30:00Z").timestamp() * 1000),
            )
            with patch("app.boss_flow._collect_liquidity_context", return_value={"pools": [], "recent_reactions": []}), patch.object(
                boss, "enqueue_entry", side_effect=lambda ev: enqueued_long.append(ev) or True
            ):
                boss._evaluate_wait_watch_on_tick(q3)
            self.assertEqual(len(enqueued_long), 0)
            self.assertIn("xauusdc", boss._watch_list)

            ltf_confirm_long = _make_ohlcv_df("2026-06-01T08:20:00Z", 27, "5min", 2500.0)
            ltf_confirm_long.loc[ltf_confirm_long.index[-1], ["open", "high", "low", "close"]] = [
                2496.8,
                2498.4,
                2496.3,
                2498.1,
            ]
            boss.market_data = SimpleNamespace(
                get_closed_frames=lambda _sym: {"4h": htf_df, "1h": mtf_df, "5m": ltf_confirm_long},
                get_latest_quote=lambda _sym: None,
            )
            q4 = SimpleNamespace(
                symbol="XAUUSDc",
                bid=Decimal("2498.0"),
                ask=Decimal("2498.3"),
                time_msc=int(pd.Timestamp("2026-06-01T10:35:00Z").timestamp() * 1000),
            )
            with patch("app.boss_flow._collect_liquidity_context", return_value={"pools": [], "recent_reactions": []}), patch.object(
                boss, "enqueue_entry", side_effect=lambda ev: enqueued_long.append(ev) or True
            ):
                boss._evaluate_wait_watch_on_tick(q4)
            self.assertEqual(len(enqueued_long), 1)
            boss.stop()

    def test_min_score_propagates_to_payload_aux_context_and_process_event(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            data_dir = root / "data"
            prompt_file = root / "prompts" / "AI_Signal_Review.md"
            prompt_file.parent.mkdir(parents=True, exist_ok=True)
            prompt_file.write_text("# Prompt", encoding="utf-8")

            seen_payloads: list[dict[str, object]] = []

            def _fake_runner(p, **_kw):
                seen_payloads.append(p)
                return {
                    "signal_id": p["signal_id"],
                    "archetype": "TREND_PULLBACK",
                    "decision": "NO_SETUP",
                    "total_score": 50,
                    "setup": None,
                    "watch_plan": None,
                }

            boss = BossFlowManager(
                settings=Settings(),
                root_dir=root,
                data_dir=data_dir,
                prompt_path=prompt_file,
                runner=_fake_runner,
            )
            boss.update_config(min_score=65, notify_telegram=False, enable_external_positioning=False)
            aux = boss.resolve_runtime_aux_context(
                "BTCUSDc",
                ltf_tf="5m",
                mtf_tf="1h",
                as_of=pd.Timestamp("2026-06-01T10:15:00Z"),
            )
            self.assertEqual(aux["min_score"], 65)

            ltf_df = _make_ohlcv_df("2026-06-01T08:00:00Z", 27, "5min", 49200.0)
            mtf_df = _make_ohlcv_df("2026-05-30T00:00:00Z", 40, "1h", 49200.0)
            htf_df = _make_ohlcv_df("2026-05-25T00:00:00Z", 40, "4h", 49200.0)
            payload = build_signal_review_payload(
                signal_id="MS:1",
                mode="paper",
                as_of=pd.Timestamp("2026-06-01T10:15:00Z"),
                symbol="BTCUSDc",
                bid=49200.0,
                ask=49205.0,
                htf_df=htf_df,
                mtf_df=mtf_df,
                ltf_df=ltf_df,
                **aux,
            )
            self.assertEqual(payload["min_score"], 65)

            boss.update_config(min_score=70)
            boss.process_event({"flow_id": "B1", "payload": payload})
            self.assertEqual(len(seen_payloads), 1)
            self.assertEqual(seen_payloads[0]["min_score"], 70)
            boss.stop()

    def test_watch_caps_remaining_wakeups_and_enforces_min_wakeup_gap(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            data_dir = root / "data"
            prompt_file = root / "prompts" / "AI_Signal_Review.md"
            prompt_file.parent.mkdir(parents=True, exist_ok=True)
            prompt_file.write_text("# Prompt", encoding="utf-8")

            htf_df = _make_ohlcv_df("2026-05-25T00:00:00Z", 50, "4h", 2500.0)
            mtf_df = _make_ohlcv_df("2026-05-30T00:00:00Z", 60, "1h", 2500.0)
            ltf_5m = _make_ohlcv_df("2026-06-01T08:00:00Z", 27, "5min", 2505.0)
            micro_1m = _make_ohlcv_df("2026-06-01T09:30:00Z", 46, "1min", 2505.0)

            as_of_init = pd.Timestamp("2026-06-01T10:15:05Z")
            init_payload = build_signal_review_payload(
                signal_id="B11:init",
                mode="paper",
                as_of=as_of_init,
                symbol="BTCUSDc",
                bid=2504.0,
                ask=2504.3,
                htf_tf="4h",
                mtf_tf="1h",
                ltf_tf="5m",
                htf_df=htf_df,
                mtf_df=mtf_df,
                ltf_df=ltf_5m,
                micro_df=micro_1m,
            )

            boss = BossFlowManager(
                settings=Settings(),
                root_dir=root,
                data_dir=data_dir,
                prompt_path=prompt_file,
                runner=lambda p, **_kw: {
                    "signal_id": p["signal_id"],
                    "archetype": "TREND_PULLBACK",
                    "decision": "WAIT_SETUP",
                    "total_score": 58,
                    "setup": None,
                    "watch_plan": {
                        "archetype": "TREND_PULLBACK",
                        "expected_side": "long",
                        "ideal_entry_zone": [2497.0, 2500.0],
                        "invalidation_price": 2495.0,
                        "target_price": 2512.0,
                        "trigger_condition": "Wait bull pinbar on 1m.",
                    },
                },
            )
            boss.update_config(notify_telegram=False, watch_wait_bars=6, enable_external_positioning=False)
            boss.market_data = SimpleNamespace(connected=True, get_latest_quote=lambda _s: None)
            engine_frames: dict[str, pd.DataFrame] = {
                "4h": htf_df,
                "1h": mtf_df,
                "5min": ltf_5m,
                "1min": micro_1m,
            }
            fake_auto_mgr = SimpleNamespace(
                get_engine=lambda sym: SimpleNamespace(_frames=engine_frames) if sym.upper().startswith("BTC") else None
            )
            boss.bind_runtime_sources(auto_manager=fake_auto_mgr)
            boss.process_event({"flow_id": "B11", "payload": init_payload})
            self.assertEqual(boss._watch_list["btcusdc"]["remaining_wakeups"], 3)

            micro_pin_1 = _make_ohlcv_df("2026-06-01T09:30:00Z", 47, "1min", 2505.0)
            micro_pin_1.loc[micro_pin_1.index[-1], ["open", "high", "low", "close"]] = [
                2499.0,
                2500.0,
                2496.5,
                2499.6,
            ]
            engine_frames["1min"] = micro_pin_1
            t1_msc = int(pd.Timestamp("2026-06-01T10:17:02Z").timestamp() * 1000)
            enqueued: list[dict[str, object]] = []
            with patch.object(boss, "enqueue_entry", side_effect=lambda ev: enqueued.append(ev) or True):
                boss._evaluate_wait_watch_on_tick(
                    SimpleNamespace(symbol="BTCUSDc", bid=Decimal("2499.5"), ask=Decimal("2499.8"), time_msc=t1_msc)
                )
            self.assertEqual(len(enqueued), 1)
            self.assertEqual(enqueued[0]["watch_remaining_wakeups"], 2)
            self.assertEqual(enqueued[0]["watch_wakeup_msc"], t1_msc)

            boss.process_event(enqueued[0])
            self.assertEqual(boss._watch_list["btcusdc"]["remaining_wakeups"], 2)
            self.assertEqual(boss._watch_list["btcusdc"]["last_wakeup_msc"], t1_msc)

            micro_pin_2 = _make_ohlcv_df("2026-06-01T09:30:00Z", 48, "1min", 2505.0)
            micro_pin_2.loc[micro_pin_2.index[-1], ["open", "high", "low", "close"]] = [
                2499.0,
                2500.0,
                2496.6,
                2499.7,
            ]
            engine_frames["1min"] = micro_pin_2
            t2_too_soon_msc = int(pd.Timestamp("2026-06-01T10:18:02Z").timestamp() * 1000)
            enqueued_2: list[dict[str, object]] = []
            with patch.object(boss, "enqueue_entry", side_effect=lambda ev: enqueued_2.append(ev) or True):
                boss._evaluate_wait_watch_on_tick(
                    SimpleNamespace(
                        symbol="BTCUSDc",
                        bid=Decimal("2499.6"),
                        ask=Decimal("2499.9"),
                        time_msc=t2_too_soon_msc,
                    )
                )
            self.assertEqual(len(enqueued_2), 0)
            self.assertIn("btcusdc", boss._watch_list)

            boss.process_event(
                {
                    "flow_id": "WATCH(B11)",
                    "origin_flow_id": "B11",
                    "watch_remaining_bars": 4,
                    "watch_remaining_wakeups": 0,
                    "watch_wakeup_msc": t1_msc,
                    "payload": init_payload,
                }
            )
            self.assertNotIn("btcusdc", boss._watch_list)
            boss.stop()

    def test_pre_llm_completeness_gate_and_boss_ops_1m_monthly_isolation(self) -> None:
        from app.ohlcv_store import ParquetOHLCVStore
        from tools.radartrading_ops.boss_ops import _load_tf_frame_from_store

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            data_dir = root / "data"
            prompt_file = root / "prompts" / "AI_Signal_Review.md"
            prompt_file.parent.mkdir(parents=True, exist_ok=True)
            prompt_file.write_text("# Prompt", encoding="utf-8")

            invoked = {"n": 0}

            def _should_not_run(_p: dict, **_kw: object) -> dict:
                invoked["n"] += 1
                return {"decision": "NO_SETUP", "total_score": 0}

            boss = BossFlowManager(
                settings=Settings(),
                root_dir=root,
                data_dir=data_dir,
                prompt_path=prompt_file,
                runner=_should_not_run,
            )
            boss.update_config(notify_telegram=False, enable_external_positioning=False)
            bad_payload = {
                "signal_id": "BAD:1",
                "mode": "paper",
                "symbol": "BTCUSDc",
                "current_price": {"bid": 0.0, "ask": 0.0},
                "timeframes": {
                    "htf": {"tf": "4h", "candles": [["2026-06-01T00:00:00+00:00", 1, 2, 1, 2, 10]]},
                    "mtf": {"tf": "1h", "candles": [["2026-06-01T00:00:00+00:00", 1, 2, 1, 2, 10]]},
                    "ltf": {"tf": "5m", "candles": []},
                },
            }
            rec = boss.process_event({"flow_id": "B1", "payload": bad_payload})
            self.assertEqual(invoked["n"], 0)
            self.assertEqual(rec["elapsed_seconds"], 0.0)
            self.assertEqual(rec["review"]["decision"], "NO_SETUP")
            self.assertIn("MISSING_LTF_CANDLES", rec["review"]["gate_failures"])
            self.assertIn("INVALID_CURRENT_PRICE", rec["review"]["gate_failures"])
            boss.stop()

            ohlcv_store = ParquetOHLCVStore(str(root / "ohlcv"))
            monthly_df = _make_ohlcv_df("2025-01-01T00:00:00Z", 12, "30D", 49000.0)
            ohlcv_store.save_frame("1M", "BTCUSDc", monthly_df)
            self.assertTrue(_load_tf_frame_from_store(ohlcv_store, "BTCUSDc", "1m").empty)
            self.assertTrue(_load_tf_frame_from_store(ohlcv_store, "BTCUSDc", "1min").empty)

            real_1m = _make_ohlcv_df("2026-06-01T09:00:00Z", 25, "1min", 49200.0)
            ohlcv_store.save_frame("1min", "BTCUSDc", real_1m)
            loaded_1m = _load_tf_frame_from_store(ohlcv_store, "BTCUSDc", "1m")
            self.assertEqual(len(loaded_1m), 25)

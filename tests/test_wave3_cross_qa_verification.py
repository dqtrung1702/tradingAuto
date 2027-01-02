from __future__ import annotations

from datetime import datetime, timezone
from decimal import Decimal
import json
import math
from pathlib import Path
import sqlite3
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import MagicMock, patch

from fastapi import HTTPException
import numpy as np
import pandas as pd

from app import boss_flow, llm_audit, live_trading, map_plan_archive, plan_api
from app.paper_store import PaperPosition, PaperStore, PaperTrade, PaperTradingError
from app.smc_risk import check_momentum_tp_extension
from app.smc_strategy import SMCZone, find_ote_confluence_zones
import scripts.backtest_live_parity as blp
from scripts import research_journal as rj
from tools import parity_drift_audit as pda
from tools.radartrading_ops import boss_ops
from tools.radartrading_ops.file_io import _AtomicFileLock


def _make_ohlcv(
    n: int,
    *,
    start: str = "2026-06-01 00:00:00",
    freq: str = "15min",
    base: float = 2000.0,
    step: float = 0.5,
    span: float = 2.0,
) -> pd.DataFrame:
    ts = pd.date_range(start=start, periods=n, freq=freq, tz="UTC")
    opens = np.array([base + i * step for i in range(n)], dtype=float)
    closes = opens + (step * 0.8 if step != 0 else 0.4)
    highs = np.maximum(opens, closes) + span * 0.25
    lows = np.minimum(opens, closes) - span * 0.25
    return pd.DataFrame(
        {
            "datetime": ts,
            "open": opens,
            "high": highs,
            "low": lows,
            "close": closes,
            "volume": np.full(n, 100.0),
        }
    )


def _mirror_ohlcv(df: pd.DataFrame, pivot: float = 4000.0) -> pd.DataFrame:
    out = df.copy()
    out["open"] = pivot - df["open"]
    out["close"] = pivot - df["close"]
    out["high"] = pivot - df["low"]
    out["low"] = pivot - df["high"]
    return out


class _DummyStream:
    def __init__(self, symbol: str = "XAUUSDc") -> None:
        self.symbol = symbol
        self.tick_msc = np.empty(0, dtype=np.int64)
        self.tick_bid = np.empty(0, dtype=np.float64)
        self.tick_ask = np.empty(0, dtype=np.float64)
        self.sub_msc = np.empty(0, dtype=np.int64)
        self.sub_bid = np.empty(0, dtype=np.float64)
        self.sub_ask = np.empty(0, dtype=np.float64)


class TestWave3CrossQAVerification(unittest.TestCase):
    def test_ex05_multi_partial_and_loss_resurrection_balance_invariants(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            store = PaperStore(Path(tmp) / "paper.sqlite3")
            store.initialize(initial_balance=Decimal("10000"), leverage=100)

            pos = PaperPosition(
                position_id="501",
                symbol="XAUUSDm",
                side="buy",
                volume=Decimal("1.0"),
                entry_price=Decimal("3000"),
                stop_loss=Decimal("2990"),
                take_profit=Decimal("3030"),
                opened_at_msc=1_700_000_000_000,
                margin_used=Decimal("0"),
            )
            store.upsert_live_position(pos, origin="manual")
            store.realize_partial_close(
                "501",
                remaining_volume=Decimal("0.6"),
                realized_partial_pnl=Decimal("80"),
                stop_loss=Decimal("3000"),
                take_profit=Decimal("3030"),
                partial_exit_price=Decimal("3020"),
                partial_closed_at_msc=1_700_000_010_000,
            )
            store.realize_partial_close(
                "501",
                remaining_volume=Decimal("0.3"),
                realized_partial_pnl=Decimal("45"),
                stop_loss=Decimal("3002"),
                take_profit=Decimal("3030"),
                partial_exit_price=Decimal("3015"),
                partial_closed_at_msc=1_700_000_015_000,
            )
            self.assertEqual(store.get_account().balance, Decimal("10125"))

            runner = PaperPosition(
                position_id="501",
                symbol="XAUUSDm",
                side="buy",
                volume=Decimal("0.3"),
                entry_price=Decimal("3000"),
                stop_loss=Decimal("3002"),
                take_profit=Decimal("3030"),
                opened_at_msc=1_700_000_000_000,
                margin_used=Decimal("0"),
            )
            store.close_position(
                "501",
                PaperTrade(
                    position=runner,
                    exit_price=Decimal("2995"),
                    closed_at_msc=1_700_000_020_000,
                    reason="stop_loss",
                    realized_pnl=Decimal("-15"),
                ),
                aggregate_partial=True,
            )
            self.assertEqual(store.get_account().balance, Decimal("10110"))

            store.upsert_live_position(runner, origin="manual")
            self.assertEqual(store.get_account().balance, Decimal("10125"))

            store.close_position(
                "501",
                PaperTrade(
                    position=pos,
                    exit_price=Decimal("2995"),
                    closed_at_msc=1_700_000_030_000,
                    reason="stop_loss",
                    realized_pnl=Decimal("110"),
                ),
                aggregate_partial=False,
            )
            self.assertEqual(store.get_account().balance, Decimal("10110"))

            store.upsert_live_position(runner, origin="manual")
            self.assertEqual(store.get_account().balance, Decimal("10125"))

            pos_loss = PaperPosition(
                position_id="502",
                symbol="XAUUSDm",
                side="sell",
                volume=Decimal("0.2"),
                entry_price=Decimal("3000"),
                stop_loss=Decimal("3010"),
                take_profit=Decimal("2980"),
                opened_at_msc=1_700_000_040_000,
                margin_used=Decimal("0"),
            )
            store.upsert_live_position(pos_loss, origin="manual")
            store.close_position(
                "502",
                PaperTrade(
                    position=pos_loss,
                    exit_price=Decimal("3010"),
                    closed_at_msc=1_700_000_050_000,
                    reason="stop_loss",
                    realized_pnl=Decimal("-60"),
                ),
            )
            self.assertEqual(store.get_account().balance, Decimal("10065"))
            store.upsert_live_position(pos_loss, origin="manual")
            self.assertEqual(store.get_account().balance, Decimal("10125"))

    def test_ex07_live_trading_rejects_zero_negative_float_and_whitespace_history_match(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            store = PaperStore(Path(tmp) / "live.sqlite3")
            store.initialize(initial_balance=Decimal("10000"), leverage=100)
            svc = live_trading.LiveMT5TradingService(
                settings=SimpleNamespace(symbol="XAUUSDm"),
                market_data=MagicMock(),
                store=store,
            )
            fake_mt5 = SimpleNamespace(
                orders_get=MagicMock(),
                order_send=MagicMock(),
                positions_get=MagicMock(),
            )
            bad_ids = ["0", "-1", 0, -5, 12.5, True, False, "", "   ", "12abc", None]
            with patch.object(live_trading, "mt5", fake_mt5):
                for bad in bad_ids:
                    with self.assertRaises(PaperTradingError, msg=f"cancel failed for {bad!r}"):
                        svc.cancel_pending_order(bad)
                    with self.assertRaises(PaperTradingError, msg=f"close failed for {bad!r}"):
                        svc.close_position(bad)

            fake_mt5.orders_get.assert_not_called()
            fake_mt5.order_send.assert_not_called()
            fake_mt5.positions_get.assert_not_called()

            pos = PaperPosition(
                position_id="777111",
                symbol="XAUUSDm",
                side="buy",
                volume=Decimal("0.1"),
                entry_price=Decimal("3000"),
                stop_loss=Decimal("2990"),
                take_profit=Decimal("3020"),
                opened_at_msc=1_700_000_000_000,
                margin_used=Decimal("0"),
            )
            store.upsert_live_position(pos, origin="manual")
            store.close_position(
                "777111",
                PaperTrade(
                    position=pos,
                    exit_price=Decimal("3015"),
                    closed_at_msc=1_700_000_050_000,
                    reason="manual",
                    realized_pnl=Decimal("15"),
                ),
            )
            fake_mt5_closed = SimpleNamespace(
                positions_get=MagicMock(return_value=[]),
                history_deals_get=MagicMock(return_value=[]),
            )
            with patch.object(live_trading, "mt5", fake_mt5_closed):
                res = svc.close_position(" 777111 ", close_note="whitespace_note")
            self.assertEqual(res.position.position_id, "777111")
            self.assertEqual(store.get_close_notes_bulk(["777111"])["777111"]["close_note"], "whitespace_note")

    def test_ex03_plan_api_rejects_negative_and_non_finite_scores(self) -> None:
        bad_key_reqs = [
            plan_api.UpsertKeyLevelRequest(symbol="XAUUSDm", side="buy", price=3000.0, base_score=-0.1),
            plan_api.UpsertKeyLevelRequest(symbol="XAUUSDm", side="buy", price=3000.0, base_score=-5.0),
            plan_api.UpsertKeyLevelRequest(symbol="XAUUSDm", side="buy", price=3000.0, base_score=float("-inf")),
            plan_api.UpsertKeyLevelRequest(symbol="XAUUSDm", side="buy", price=0.0, base_score=3.0),
            plan_api.UpsertKeyLevelRequest(symbol="XAUUSDm", side="buy", price=-100.0, base_score=3.0),
        ]
        for req in bad_key_reqs:
            with self.assertRaises(HTTPException) as ctx:
                plan_api.upsert_key_level(req)
            self.assertEqual(ctx.exception.status_code, 400)

        bad_zone_reqs = [
            plan_api.UpsertAvoidZoneRequest(symbol="XAUUSDm", lower=3000.0, upper=3010.0, min_pool_score=-0.5),
            plan_api.UpsertAvoidZoneRequest(symbol="XAUUSDm", lower=3000.0, upper=3010.0, min_pool_score=float("inf")),
            plan_api.UpsertAvoidZoneRequest(symbol="XAUUSDm", lower=3000.0, upper=3000.0, min_pool_score=3.5),
            plan_api.UpsertAvoidZoneRequest(symbol="XAUUSDm", lower=-10.0, upper=3010.0, min_pool_score=3.5),
        ]
        for req in bad_zone_reqs:
            with self.assertRaises(HTTPException) as ctx:
                plan_api.add_avoid_zone(req)
            self.assertEqual(ctx.exception.status_code, 400)

    def test_ex02_and_ex04_boss_count_none_iterable_and_executed_html_escape(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            live_exec = MagicMock()
            live_exec.open_positions.return_value = None
            mgr = boss_flow.BossFlowManager(
                settings=SimpleNamespace(),
                live_executor=live_exec,
                data_dir=Path(tmp),
            )
            self.assertIsNone(mgr._count_open_for_symbol("XAUUSDm", live_mode=True))

            sent: list[str] = []
            with (
                patch("app.notifier.dispatch_telegram_notify", side_effect=lambda _s, txt, **_kw: sent.append(txt)),
                patch("app.notifier.get_chat_id_for_symbol", return_value="1"),
                patch("app.notifier.get_bot_token_for_symbol", return_value="t"),
            ):
                mgr._notify_telegram_review(
                    event={"symbol": "XAU<m>", "flow_id": "X5"},
                    review={
                        "decision": "ENTER_NOW",
                        "total_score": 88,
                        "ai_setup": {
                            "side": "buy",
                            "entry": 3000,
                            "stop_loss": 2990,
                            "take_profit": 3030,
                            "net_rr": 3.0,
                            "setup_reason": "Sweep <low> & BOS > high",
                        },
                    },
                    execution={
                        "executed": True,
                        "mode": "live<1>",
                        "position_id": "id<9>&1",
                        "entry_price": "3000<x>",
                    },
                )
                mgr._notify_telegram_close_review(
                    record={
                        "symbol": "XAU<m>",
                        "flow_id": "X5",
                        "position_id": "p<9>",
                        "side": "buy",
                        "decision": "CLOSE_NOW",
                        "close_confidence_score": 95,
                        "close_reason": "Reject <high> & close",
                        "execution": {
                            "closed": True,
                            "mode": "live<1>",
                            "exit_price": "3010<x>",
                            "realized_pnl": "+50<&>",
                        },
                    }
                )

            self.assertEqual(len(sent), 2)
            for txt in sent:
                self.assertNotIn("<low>", txt)
                self.assertNotIn("<high>", txt)
                self.assertNotIn("<1>", txt)
                self.assertNotIn("<x>", txt)
                self.assertNotIn("<&>", txt)
                self.assertIn("&lt;", txt)
                self.assertIn("&amp;", txt)

    def test_ex01_llm_audit_demote_ignores_parity_lock_but_fails_closed_on_open_pos_error(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "configs").mkdir(parents=True, exist_ok=True)
            (root / "data").mkdir(parents=True, exist_ok=True)
            (root / "configs" / "flows_seed.json").write_text("[]", encoding="utf-8")

            demote_payload = {
                "flow_mode_changes": [{"flow_id": "X5", "live_mode": False, "symbol": "XAUUSDm"}]
            }
            with patch(
                "tools.radartrading_ops.roster_ssot.check_open_positions_for_flow",
                side_effect=ValueError("bad_db"),
            ):
                res = llm_audit.apply_monthly_patch(demote_payload, root_dir=root, data_dir=root / "data")
            self.assertEqual(res["applied_flow_mode_changes"], [])
            self.assertEqual(res["skipped_flow_mode_changes"][0]["reason"], "open_position_check_error:ValueError")

    def test_ex12_map_plan_archive_multiple_corrupt_quarantines_and_idempotency(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            p = Path(tmp) / "avoid_zones.parquet"
            p.write_bytes(b"corrupt_1")
            with self.assertLogs("app.map_plan_archive", level="WARNING"):
                c1 = map_plan_archive._atomic_append_parquet(p, [{"snapshot_id": "s1", "v": 1}], "s1")
            self.assertEqual(c1, 1)
            c_dup = map_plan_archive._atomic_append_parquet(p, [{"snapshot_id": "s1", "v": 1}], "s1")
            self.assertEqual(c_dup, 0)

            p.write_bytes(b"corrupt_2")
            with self.assertLogs("app.map_plan_archive", level="WARNING"):
                c2 = map_plan_archive._atomic_append_parquet(p, [{"snapshot_id": "s2", "v": 2}], "s2")
            self.assertEqual(c2, 1)
            quarantined = sorted(Path(tmp).glob("avoid_zones.parquet.corrupt.*"))
            self.assertEqual(len(quarantined), 2)
            self.assertEqual(
                {q.read_bytes() for q in quarantined},
                {b"corrupt_1", b"corrupt_2"},
            )

    def test_aud01_l1_v2_sell_side_gates_simultaneous_setup_close_trigger_bar(self) -> None:
        m_df = _make_ohlcv(25, start="2026-06-08 00:00:00", freq="4h", base=2000.0, step=-0.2, span=2.0)
        s_df = _make_ohlcv(30, start="2026-06-11 00:00:00", freq="1h", base=2000.0, step=0.0, span=1.0)
        t_df = _make_ohlcv(80, start="2026-06-12 00:00:00", freq="5min", base=1990.0, step=0.0, span=1.0)
        t_df["open"] = 1990.0
        t_df["close"] = 1989.8
        t_df["high"] = 1990.2
        t_df["low"] = 1989.4
        s_df["open"] = 1990.0
        s_df["close"] = 1989.8
        s_df["high"] = 1990.2
        s_df["low"] = 1989.4

        target_setup_open = pd.Timestamp("2026-06-12 04:00:00+00:00")
        simultaneous_trig_open = pd.Timestamp("2026-06-12 04:55:00+00:00")
        next_trig_open = pd.Timestamp("2026-06-12 05:00:00+00:00")
        entry_trig_open = pd.Timestamp("2026-06-12 05:05:00+00:00")

        sim_idx = int(t_df.index[t_df["datetime"] == simultaneous_trig_open][0])
        nxt_idx = int(t_df.index[t_df["datetime"] == next_trig_open][0])
        ent_idx = int(t_df.index[t_df["datetime"] == entry_trig_open][0])

        t_df.loc[sim_idx, ["open", "high", "low", "close"]] = [1995.0, 2005.0, 1994.8, 2004.5]
        t_df.loc[nxt_idx, ["open", "high", "low", "close"]] = [1995.0, 1999.0, 1994.5, 1995.5]
        t_df.loc[ent_idx, ["open", "high", "low", "close"]] = [1995.5, 1995.8, 1992.5, 1993.0]

        zone_formed = pd.Timestamp("2026-06-12 02:00:00+00:00")
        poi_zone = SMCZone(
            lower=1998.0,
            upper=2000.0,
            side="sell",
            kind="order_block",
            formed_at=zone_formed,
            confirmed_at=zone_formed + pd.Timedelta(hours=1),
        )
        ep = SimpleNamespace(zone=poi_zone, has_ob_fvg_overlap=False, dr_pos=0.7)

        def _fake_pois(s_win: pd.DataFrame, bias: str, **kwargs: object) -> list[object]:
            if pd.Timestamp(s_win.iloc[-1]["datetime"]) >= target_setup_open:
                return [ep]
            return []

        mss_called_at: list[pd.Timestamp] = []

        def _fake_mss(df_t: pd.DataFrame, bias: str, **kwargs: object) -> bool:
            mss_called_at.append(pd.Timestamp(df_t.iloc[-1]["datetime"]))
            return False

        frames = {"5min": t_df, "1h": s_df, "4h": m_df}
        with patch.object(blp, "determine_structure_bias", return_value="sell"), patch.object(
            blp, "find_institutional_pois", side_effect=_fake_pois
        ), patch.object(blp, "find_order_blocks", return_value=[poi_zone]), patch.object(
            blp, "has_mss_displacement", side_effect=_fake_mss
        ):
            blp.backtest_l1_v2_flow(
                "XAUUSDc",
                "5min",
                "1h",
                "4h",
                frames,
                _DummyStream(),
                [],
                pd.Timestamp("2026-06-12 04:00:00+00:00"),
                ob_only=True,
                swing_left=2,
                disp_mult=0.5,
                buf_mult=0.7,
                primary_rr=1.5,
                align_setup=False,
                london_ny_only=False,
                trigger_invalidation=True,
                live_cent_mode=False,
            )

        self.assertNotIn(simultaneous_trig_open, mss_called_at)
        self.assertNotIn(next_trig_open, mss_called_at)
        self.assertIn(entry_trig_open, mss_called_at)

    def test_aud02_momentum_tp_extension_ignores_non_finite_opposing_levels(self) -> None:
        df_buy = _make_ohlcv(30, step=1.2, span=0.4)
        df_buy.loc[df_buy.index[-1], "open"] = float(df_buy["close"].iloc[-2])
        df_buy.loc[df_buy.index[-1], "close"] = float(df_buy["open"].iloc[-1]) + 2.5
        df_buy.loc[df_buy.index[-1], "high"] = float(df_buy["close"].iloc[-1]) + 0.1
        df_buy.loc[df_buy.index[-1], "low"] = float(df_buy["open"].iloc[-1]) - 0.1

        last_c = Decimal(str(round(float(df_buy["close"].iloc[-1]), 4)))
        entry = last_c - Decimal("10")
        tp = last_c + Decimal("0.5")
        sl = entry - Decimal("5")

        ok, new_tp, new_sl, _ = check_momentum_tp_extension(
            "buy",
            entry,
            sl,
            tp,
            last_c,
            df_buy,
            opposing_levels=[float("nan"), float("inf"), float("-inf")],
        )
        self.assertTrue(ok)
        self.assertIsNotNone(new_tp)
        self.assertIsNotNone(new_sl)

    def test_aud03_ote_confluence_neg_inf_origin_fails_closed(self) -> None:
        ts = pd.date_range("2026-06-15 00:00:00", periods=32, freq="1h", tz="UTC")
        closes = [
            105.0, 104.0, 103.0, 102.0, 101.0,
            100.0,
            101.5, 103.0, 104.5, 106.0,
            108.0,
            106.5, 105.5, 105.0, 106.0,
            107.0, 109.5, 112.0, 114.5, 116.0,
            118.0, 117.0, 116.0, 115.0, 113.5,
            112.0, 111.0, 110.0, 109.5, 109.0,
            109.2, 109.5,
        ]
        opens = [closes[0] - 0.5] + [closes[i - 1] for i in range(1, len(closes))]
        highs = [max(o, c) + 0.6 for o, c in zip(opens, closes)]
        lows = [min(o, c) - 0.6 for o, c in zip(opens, closes)]
        lows[5] = 99.0
        highs[10] = 108.8
        highs[20] = 119.5
        df_buy = pd.DataFrame(
            {"datetime": ts, "open": opens, "high": highs, "low": lows, "close": closes, "volume": [100.0] * len(ts)}
        )
        df_buy.loc[12, "low"] = float("-inf")
        res_buy = find_ote_confluence_zones(df_buy, "buy", left=2, min_leg_atr=1.0)
        self.assertEqual(res_buy, [])

        df_sell = _mirror_ohlcv(df_buy.assign(low=lows), pivot=220.0)
        df_sell.loc[12, "high"] = float("inf")
        res_sell = find_ote_confluence_zones(df_sell, "sell", left=2, min_leg_atr=1.0)
        self.assertEqual(res_sell, [])

    def test_opt01_daily_stop_symbols_vs_forex_with_ledger(self) -> None:
        base_dt = datetime(2026, 4, 10, 12, 0, tzinfo=timezone.utc)
        entry_msc = int(base_dt.timestamp() * 1000)
        prior_close_msc = entry_msc - 300_000
        ledger = pda.DailyCumulativeRLedger.from_events([prior_close_msc], [-5.0])

        for sym, fid in (("XAUUSDc", "X1"), ("BTCUSDc", "B1"), ("USOILc", "O1"), ("USTECc", "T1")):
            reasons = pda._detect_bt_only_gate_reasons(
                {"flow_id": fid, "symbol": sym, "side": "buy", "entry_msc": entry_msc},
                flow_db_history=[],
                flow_prior_bt_trades=[],
                carry_busy_map={},
                news_windows=[],
                tick_gaps_by_sym={},
                db_cum_r_ledger=ledger,
                enforces_news_blackout=False,
            )
            self.assertTrue(any("flow_daily_stop_" in r for r in reasons), sym)

        for sym, fid in (("EURUSDc", "E1"), ("GBPUSDc", "G1"), ("USDJPYc", "J1")):
            reasons = pda._detect_bt_only_gate_reasons(
                {"flow_id": fid, "symbol": sym, "side": "sell", "entry_msc": entry_msc},
                flow_db_history=[],
                flow_prior_bt_trades=[],
                carry_busy_map={},
                news_windows=[],
                tick_gaps_by_sym={},
                db_cum_r_ledger=ledger,
                enforces_news_blackout=False,
            )
            self.assertFalse(any("flow_daily_stop_" in r for r in reasons), sym)

    def test_opt02_missing_db_corrupt_rows_and_whitespace_origin_fallback(self) -> None:
        self.assertEqual(
            boss_ops._normalize_boss_flow_id({"origin_flow_id": "   ", "flow_id": "WATCH(x5)"}),
            "X5",
        )
        self.assertEqual(
            boss_ops._normalize_boss_flow_id({"origin_flow_id": "WATCH()", "flow_id": "REPLAY:e1"}),
            "E1",
        )
        self.assertEqual(
            boss_ops._normalize_boss_flow_id({"origin_flow_id": "REPLAY:", "flow_id": "   "}, default="DEF"),
            "DEF",
        )

        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            (root / "data").mkdir(parents=True, exist_ok=True)
            rep_missing = boss_ops.audit_boss_operations(root_dir=root, days=10)
            self.assertFalse(rep_missing["paper_account"]["db_exists"])
            self.assertIsNone(rep_missing["paper_account"]["balance"])
            self.assertIsNone(boss_ops._read_boss_paper_summary_readonly(root / "data" / "boss_paper.db", 0))

            boss_db = root / "data" / "boss_paper.db"
            now_msc = int(datetime.now(timezone.utc).timestamp() * 1000)
            conn = sqlite3.connect(str(boss_db))
            try:
                conn.execute("CREATE TABLE paper_account (id INTEGER PRIMARY KEY, balance TEXT)")
                conn.execute("INSERT INTO paper_account VALUES (1, NULL)")
                conn.execute("CREATE TABLE open_positions (position_id TEXT PRIMARY KEY)")
                conn.execute(
                    "CREATE TABLE closed_trades (position_id TEXT PRIMARY KEY, closed_at_msc INTEGER, realized_pnl TEXT)"
                )
                conn.execute("INSERT INTO closed_trades VALUES ('c1', ?, '50.0')", (now_msc,))
                conn.execute("INSERT INTO closed_trades VALUES ('c2', ?, NULL)", (now_msc,))
                conn.execute("INSERT INTO closed_trades VALUES ('c3', ?, 'nan')", (now_msc,))
                conn.execute("INSERT INTO closed_trades VALUES ('c4', ?, 'inf')", (now_msc,))
                conn.execute("INSERT INTO closed_trades VALUES ('c5', ?, '-25.0')", (now_msc,))
                conn.commit()
            finally:
                conn.close()

            rep_dirty = boss_ops.audit_boss_operations(root_dir=root, days=10)
            p_acc = rep_dirty["paper_account"]
            self.assertTrue(p_acc["db_exists"])
            self.assertEqual(p_acc["balance"], 0.0)
            self.assertEqual(p_acc["closed_count"], 2)
            self.assertEqual(p_acc["wins"], 1)
            self.assertEqual(p_acc["losses"], 1)
            self.assertEqual(p_acc["net_pnl"], 25.0)
            self.assertEqual(p_acc["profit_factor"], 2.0)
            self.assertTrue(math.isfinite(p_acc["net_pnl"]))

    def test_opt03_atomic_file_lock_preserves_foreign_or_empty_lock(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            lock_p = Path(td) / "shared.lock"
            lock = _AtomicFileLock(lock_p, timeout_sec=0.5)

            lock_p.write_text("", encoding="utf-8")
            self.assertFalse(lock._owns_current_lock_file())
            lock.__exit__(None, None, None)
            self.assertTrue(lock_p.exists())

            lock_p.write_text(json.dumps({"token": "other:999"}), encoding="utf-8")
            self.assertFalse(lock._owns_current_lock_file())
            lock.__exit__(None, None, None)
            self.assertTrue(lock_p.exists())

    def test_opt04_journal_mixed_offsets_and_naive_now_sorting(self) -> None:
        entries = [
            {
                "id": "e_minus5_latest",
                "logged_at_utc": "2026-04-01T08:00:00-05:00",
                "flows": ["X1"],
                "kind": "rnd",
                "verdict": "ADOPTED",
                "title": "Latest UTC (13:00Z)",
                "params_proven": "p3",
            },
            {
                "id": "e_utc_mid",
                "logged_at_utc": "2026-04-01T10:00:00Z",
                "flows": ["X1"],
                "kind": "rnd",
                "verdict": "MONITOR",
                "title": "Mid UTC (10:00Z)",
                "params_proven": "p2",
            },
            {
                "id": "e_plus7_earliest",
                "logged_at_utc": "2026-04-01T15:00:00+07:00",
                "flows": ["X1"],
                "kind": "rnd",
                "verdict": "REJECTED",
                "title": "Earliest UTC (08:00Z)",
                "params_proven": "p1",
            },
        ]
        naive_now = datetime(2026, 4, 15, 0, 0, 0)
        queried = rj.query_entries(entries, flows=["X1"], days=30, now=naive_now)
        self.assertEqual([e["id"] for e in queried], ["e_minus5_latest", "e_utc_mid", "e_plus7_earliest"])
        summary = rj.summarize_by_flow(entries, now=naive_now)
        self.assertEqual(summary["X1"]["last_verdict"], "ADOPTED")
        self.assertEqual(summary["X1"]["last_params_proven"], "p3")


if __name__ == "__main__":
    unittest.main()

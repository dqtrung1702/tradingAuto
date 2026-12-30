from __future__ import annotations

from dataclasses import asdict
from datetime import datetime, timedelta, timezone
from decimal import Decimal
import json
from pathlib import Path
from types import SimpleNamespace
from typing import Any
import unittest
from unittest.mock import MagicMock, patch

import pandas as pd

from app import effective_config as ec
from app import experimental_flows as ef
from app import liquidity_context as lc
from app.config import Settings
from app.live_trading import LiveMT5TradingService
from app.paper_store import PaperAutoState, PaperStore
from app.paper_trading import PaperPosition, PaperTrade, Quote
from app.smc_data_quality import filter_strategy_bars


class _FakeMT5:
    TRADE_ACTION_SLTP = 6
    TRADE_ACTION_DEAL = 1
    TRADE_RETCODE_DONE = 10009
    ORDER_TYPE_BUY = 0
    ORDER_TYPE_SELL = 1
    DEAL_REASON_SL = 4
    DEAL_REASON_TP = 5
    DEAL_REASON_CLIENT = 0

    def __init__(self) -> None:
        self.positions: list[Any] = []
        self.deals_by_ticket: dict[int, list[Any]] = {}
        self.order_send_calls: list[dict[str, Any]] = []
        self.order_send_retcode: int = 10009

    def positions_get(self, ticket: int | None = None, symbol: str | None = None) -> list[Any]:
        out = list(self.positions)
        if ticket is not None:
            out = [p for p in out if int(p.ticket) == int(ticket)]
        if symbol is not None:
            out = [p for p in out if str(p.symbol) == str(symbol)]
        return out

    def history_deals_get(self, position: int | None = None, **kwargs: Any) -> list[Any]:
        if position is not None:
            return list(self.deals_by_ticket.get(int(position), []))
        return []

    def order_send(self, req: dict[str, Any]) -> Any:
        self.order_send_calls.append(dict(req))
        return SimpleNamespace(retcode=self.order_send_retcode, comment="mock")

    def account_info(self) -> Any:
        return SimpleNamespace(currency="USD", balance=1000.0, equity=1000.0, margin=0.0, margin_free=1000.0)

    def symbol_info(self, symbol: str) -> Any:
        return SimpleNamespace(digits=2, trade_tick_size=0.01, point=0.01)


def _make_live_service(tmp_dir: Path) -> tuple[LiveMT5TradingService, PaperStore, _FakeMT5]:
    db_path = tmp_dir / "live_test.sqlite3"
    store = PaperStore(db_path)
    store.initialize(Decimal("1000"))
    settings = Settings(
        paper_db_path=str(db_path),
        ohlcv_dir=str(tmp_dir / "ohlcv"),
        mt5_trading_enabled=True,
    )
    market_data = MagicMock()
    svc = LiveMT5TradingService(settings=settings, store=store, market_data=market_data)
    fake_mt5 = _FakeMT5()
    svc._mt5 = fake_mt5
    svc._initialized = True
    return svc, store, fake_mt5


class CrossAuditInfraTests(unittest.TestCase):
    def test_s2_1_partial_close_records_initial_volume_and_no_double_pnl(self) -> None:
        import tempfile

        with tempfile.TemporaryDirectory() as td:
            svc, store, fake_mt5 = _make_live_service(Path(td))
            ticket = 1001
            pos = PaperPosition(
                position_id=str(ticket),
                symbol="BTCUSDc",
                side="buy",
                volume=Decimal("0.04"),
                entry_price=Decimal("47000.00"),
                stop_loss=Decimal("46800.00"),
                take_profit=Decimal("47400.00"),
                opened_at_msc=1700000000000,
                margin_used=Decimal("10"),
            )
            store.open_position(pos, origin="auto_b1")
            store.realize_partial_close(
                str(ticket),
                Decimal("0.02"),
                Decimal("6.00"),
                Decimal("47100.00"),
                Decimal("47600.00"),
                partial_exit_price=Decimal("47300.00"),
                partial_closed_at_msc=1700000600000,
            )
            svc._tracked_positions[ticket] = {"position": pos, "origin": "auto_b1"}

            deals = [
                SimpleNamespace(entry=0, volume=0.04, price=47000.0, profit=0.0, swap=0.0, commission=0.0, fee=0.0, time_msc=1700000000000),
                SimpleNamespace(entry=1, volume=0.02, price=47300.0, profit=6.0, swap=0.0, commission=-0.1, fee=0.0, time_msc=1700000600000, reason=0),
                SimpleNamespace(entry=1, volume=0.02, price=47400.0, profit=8.0, swap=0.0, commission=-0.1, fee=0.0, time_msc=1700001200000, reason=5),
            ]
            fake_mt5.deals_by_ticket[ticket] = deals
            fake_mt5.positions = []

            with patch("app.live_trading.mt5", fake_mt5), patch("app.live_trading.notify_position_closed"), patch("app.live_trading.export_trade_history_md"):
                quote = Quote(symbol="BTCUSDc", bid=Decimal("47400.0"), ask=Decimal("47406.0"), time_msc=1700001205000, cursor="c1")
                svc.process_tick(quote)

            hist = store.get_history()
            self.assertEqual(len(hist), 1)
            self.assertEqual(hist[0].position.volume, Decimal("0.04"))
            self.assertEqual(hist[0].realized_pnl, Decimal("13.8"))
            self.assertEqual(hist[0].reason, "take_profit")

    def test_s2_2_load_liquidity_map_keeps_last_good_cache_on_corrupt_json(self) -> None:
        import tempfile

        with tempfile.TemporaryDirectory() as td:
            map_path = Path(td) / "daily_liquidity_map.json"
            lc.reset_liquidity_map_cache()
            try:
                now_utc = datetime(2026, 12, 20, 12, 0, tzinfo=timezone.utc)
                valid_payload = {
                    "generated_at": now_utc.isoformat(),
                    "symbols": {"XAUUSDc": {"last_price": 3650.0}},
                    "news_blackout_windows": [
                        {
                            "title": "FOMC Rate Decision",
                            "currencies": ["USD"],
                            "start_utc": (now_utc - timedelta(minutes=10)).isoformat(),
                            "end_utc": (now_utc + timedelta(minutes=10)).isoformat(),
                            "enabled": True,
                        }
                    ],
                }
                map_path.write_text(json.dumps(valid_payload), encoding="utf-8")
                first = lc.load_liquidity_map(map_path, force=True)
                self.assertEqual(len(first["news_blackout_windows"]), 1)

                map_path.write_text("{corrupt_json", encoding="utf-8")
                second = lc.load_liquidity_map(map_path, force=True)
                self.assertEqual(len(second["news_blackout_windows"]), 1)

                blk = lc.check_news_blackout("XAUUSDc", now_utc, map_path=map_path)
                self.assertIsNotNone(blk)
                self.assertIn("FOMC", str(blk))
            finally:
                lc.reset_liquidity_map_cache()

    def test_s2_3_deep_merge_three_layers(self) -> None:
        import sqlite3
        import tempfile

        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            json_path = root / "configs" / "flows_seed.json"
            json_path.parent.mkdir(parents=True, exist_ok=True)
            json_path.write_text(json.dumps({"X2": {"primary_rr": 1.88, "enabled": False}}), encoding="utf-8")

            db_path = root / "data" / "paper_trading.sqlite3"
            db_path.parent.mkdir(parents=True, exist_ok=True)
            conn = sqlite3.connect(db_path)
            conn.execute("CREATE TABLE experimental_flow_configs (flow_id TEXT PRIMARY KEY, config_json TEXT NOT NULL)")
            conn.execute("INSERT INTO experimental_flow_configs (flow_id, config_json) VALUES (?, ?)", ("X2", json.dumps({"primary_rr": 2.4})))
            conn.commit()
            conn.close()

            ov = ef.load_all_flow_overrides(db_path=db_path, root_dir=root)
            self.assertEqual(ov["X2"]["primary_rr"], 2.4)
            self.assertEqual(ov["X2"]["enabled"], False)

            snap = ec.resolve_effective_config_snapshot(db_path=db_path, root_dir=root)
            x2 = snap.get("X2")
            self.assertEqual(x2.config.primary_rr, 2.4)
            self.assertEqual(x2.config.enabled, False)
            self.assertEqual(x2.source_of("primary_rr"), ec.SOURCE_SQLITE)
            self.assertEqual(x2.source_of("enabled"), ec.SOURCE_JSON)
            self.assertEqual(x2.source_of("buffer_atr_mult"), ec.SOURCE_DEFAULT)
            eff = ef.resolve_effective_flow_configs(db_path=db_path, root_dir=root)
            self.assertEqual([asdict(c) for c in snap.configs], [asdict(c) for c in eff])

    def test_s2_5_get_auto_state_falls_back_to_legacy_when_other_symbol_exists(self) -> None:
        import tempfile

        with tempfile.TemporaryDirectory() as td:
            store = PaperStore(Path(td) / "paper.sqlite3")
            store.initialize(Decimal("1000"))
            with store._connection() as conn:
                conn.execute(
                    "UPDATE paper_auto_state SET enabled = 1, trigger_tf = '5min', setup_tf = '1h', macro_tf = '4h' WHERE id = 1"
                )
            store.save_auto_state(
                PaperAutoState(
                    enabled=False,
                    setup_json=None,
                    baseline_date=None,
                    baseline_equity=None,
                    trigger_tf="15min",
                    setup_tf="1h",
                    macro_tf="4h",
                ),
                symbol="BTCUSDc",
            )
            st_xau = store.get_auto_state("XAUUSDc")
            self.assertTrue(st_xau.enabled)
            self.assertEqual(st_xau.trigger_tf, "5min")
            st_btc = store.get_auto_state("BTCUSDc")
            self.assertFalse(st_btc.enabled)
            self.assertEqual(st_btc.trigger_tf, "15min")

    def test_s2_6_cached_15m_frame_replaces_bucket_keys_without_growth(self) -> None:
        import tempfile

        with tempfile.TemporaryDirectory() as td:
            svc, _, _ = _make_live_service(Path(td))
            base = datetime(2026, 12, 19, 10, 0, tzinfo=timezone.utc)
            df = pd.DataFrame(
                {
                    "datetime": [base + timedelta(minutes=15 * i) for i in range(25)],
                    "open": [100.0 + i for i in range(25)],
                    "high": [101.0 + i for i in range(25)],
                    "low": [99.0 + i for i in range(25)],
                    "close": [100.5 + i for i in range(25)],
                }
            )
            with patch("app.ohlcv_store.ParquetOHLCVStore.load_frame", return_value=df):
                for b in range(5):
                    ref_msc = int((base + timedelta(minutes=15 * (20 + b))).timestamp() * 1000)
                    out = svc._get_cached_15m_frame("XAUUSDc", origin="manual", ref_time_msc=ref_msc)
                    self.assertIsNotNone(out)
            keys = [k for k in svc._cached_15m_frames if k.startswith("xauusdc:15min:")]
            self.assertEqual(len(keys), 1)

    def test_s2_7_be_cooldown_and_tracked_position_preserved_on_store_error(self) -> None:
        import tempfile

        with tempfile.TemporaryDirectory() as td:
            svc, store, fake_mt5 = _make_live_service(Path(td))
            ticket = 2002
            pos = PaperPosition(
                position_id=str(ticket),
                symbol="XAUUSDc",
                side="buy",
                volume=Decimal("0.02"),
                entry_price=Decimal("3650.00"),
                stop_loss=Decimal("3640.00"),
                take_profit=Decimal("3670.00"),
                opened_at_msc=1700000000000,
                margin_used=Decimal("10"),
            )
            store.open_position(pos, origin="auto_x1")
            svc._tracked_positions[ticket] = {"position": pos, "origin": "auto_x1"}

            mt5_pos = SimpleNamespace(
                ticket=ticket,
                symbol="XAUUSDc",
                type=0,
                volume=0.02,
                price_open=3650.0,
                sl=3640.0,
                tp=3670.0,
                time_msc=1700000000000,
                comment="auto_x1",
            )
            fake_mt5.positions = [mt5_pos]
            fake_mt5.order_send_retcode = 10004

            q1 = Quote(symbol="XAUUSDc", bid=Decimal("3663.0"), ask=Decimal("3663.2"), time_msc=1700000100000, cursor="c1")
            q2 = Quote(symbol="XAUUSDc", bid=Decimal("3663.5"), ask=Decimal("3663.7"), time_msc=1700000105000, cursor="c2")
            with patch("app.live_trading.mt5", fake_mt5):
                svc.process_tick(q1)
                svc.process_tick(q2)
            self.assertEqual(len(fake_mt5.order_send_calls), 1)

            fake_mt5.positions = []
            fake_mt5.deals_by_ticket[ticket] = [
                SimpleNamespace(entry=0, volume=0.02, price=3650.0, profit=0.0, swap=0.0, commission=0.0, fee=0.0, time_msc=1700000000000),
                SimpleNamespace(entry=1, volume=0.02, price=3640.0, profit=-2.0, swap=0.0, commission=0.0, fee=0.0, time_msc=1700000200000, reason=4),
            ]
            with patch("app.live_trading.mt5", fake_mt5), patch.object(store, "close_position", side_effect=RuntimeError("db locked")), patch(
                "app.live_trading.notify_position_closed"
            ):
                svc.process_tick(Quote(symbol="XAUUSDc", bid=Decimal("3640.0"), ask=Decimal("3640.2"), time_msc=1700000201000, cursor="c3"))
            self.assertIn(ticket, svc._tracked_positions)

    def test_s2_9_tp_ext_attempts_uses_quote_time_msc(self) -> None:
        import tempfile

        with tempfile.TemporaryDirectory() as td:
            svc, store, fake_mt5 = _make_live_service(Path(td))
            ticket = 3003
            pos = PaperPosition(
                position_id=str(ticket),
                symbol="XAUUSDc",
                side="buy",
                volume=Decimal("0.01"),
                entry_price=Decimal("3650.00"),
                stop_loss=Decimal("3650.60"),
                take_profit=Decimal("3670.00"),
                opened_at_msc=1700000000000,
                margin_used=Decimal("10"),
            )
            store.open_position(pos, origin="auto_x1")
            svc._tracked_positions[ticket] = {"position": pos, "origin": "auto_x1", "be_done": True}
            fake_mt5.positions = [
                SimpleNamespace(
                    ticket=ticket,
                    symbol="XAUUSDc",
                    type=0,
                    volume=0.01,
                    price_open=3650.0,
                    sl=3650.6,
                    tp=3670.0,
                    time_msc=1700000000000,
                    comment="auto_x1",
                )
            ]
            fake_mt5.order_send_retcode = 10004
            fake_dec = SimpleNamespace(
                action="EXTEND",
                new_sl=Decimal("3660.00"),
                new_tp=Decimal("3680.00"),
                note="ext",
                wants_partial=False,
                partial_volume=Decimal("0"),
                remaining_volume=Decimal("0.01"),
                extension_levels=lambda _p: (Decimal("3660.00"), Decimal("3680.00"), "ext"),
            )
            q_msc = 1700000500000
            with patch("app.live_trading.mt5", fake_mt5), patch.object(svc, "_get_cached_15m_frame", return_value=pd.DataFrame()), patch.object(
                svc, "_opposing_htf_levels", return_value=[]
            ), patch("app.live_trading.decide_near_tp_action", return_value=fake_dec):
                svc.process_tick(Quote(symbol="XAUUSDc", bid=Decimal("3668.0"), ask=Decimal("3668.2"), time_msc=q_msc, cursor="c1"))
            self.assertEqual(svc._tp_ext_attempts.get(ticket), q_msc)

    def test_s2_10_filter_strategy_bars_and_intact_htf_excludes_unclosed_bar(self) -> None:
        base = datetime(2026, 12, 19, 0, 0, tzinfo=timezone.utc)
        rows = []
        for i in range(6):
            if i == 2:
                rows.append({"datetime": base + timedelta(minutes=15 * i), "open": 100.0, "high": 99.0, "low": 101.0, "close": 100.0})
            else:
                rows.append({"datetime": base + timedelta(minutes=15 * i), "open": 100.0, "high": 101.0, "low": 99.0, "close": 100.5})
        df = pd.DataFrame(rows)
        q = filter_strategy_bars(df, "15min", min_clean_bars=2)
        self.assertTrue(q.ready)
        self.assertEqual(len(q.frame), 3)

        htf_2 = pd.DataFrame(
            {
                "datetime": [base, base + timedelta(hours=1)],
                "open": [100.0, 100.0],
                "high": [102.0, 110.0],
                "low": [98.0, 99.0],
                "close": [101.0, 109.0],
            }
        )
        self.assertTrue(lc._is_level_intact_on_frame(105.0, "sell", None, htf_2))

    def test_s2_11_close_position_succeeds_after_sl_tp_update(self) -> None:
        import tempfile

        with tempfile.TemporaryDirectory() as td:
            store = PaperStore(Path(td) / "paper.sqlite3")
            store.initialize(Decimal("1000"))
            pos = PaperPosition(
                position_id="p_s2_11",
                symbol="XAUUSDc",
                side="buy",
                volume=Decimal("0.02"),
                entry_price=Decimal("3650.00"),
                stop_loss=Decimal("3640.00"),
                take_profit=Decimal("3670.00"),
                opened_at_msc=1700000000000,
                margin_used=Decimal("10"),
            )
            store.open_position(pos, origin="auto_x1")
            store.update_position_protection("p_s2_11", Decimal("3650.60"), Decimal("3680.00"))
            trade = PaperTrade(
                position=pos,
                exit_price=Decimal("3680.00"),
                closed_at_msc=1700001000000,
                reason="take_profit",
                realized_pnl=Decimal("6.00"),
            )
            store.close_position("p_s2_11", trade)
            hist = store.get_history()
            self.assertEqual(len(hist), 1)
            self.assertEqual(hist[0].position.position_id, "p_s2_11")

    def test_near_tp_throttle_parity_on_none_and_extend_success(self) -> None:
        import tempfile

        with tempfile.TemporaryDirectory() as td:
            svc, store, fake_mt5 = _make_live_service(Path(td))
            ticket = 3004
            pos = PaperPosition(
                position_id=str(ticket),
                symbol="XAUUSDc",
                side="buy",
                volume=Decimal("0.01"),
                entry_price=Decimal("3650.00"),
                stop_loss=Decimal("3650.60"),
                take_profit=Decimal("3670.00"),
                opened_at_msc=1700000000000,
                margin_used=Decimal("10"),
            )
            store.open_position(pos, origin="auto_x1")
            svc._tracked_positions[ticket] = {"position": pos, "origin": "auto_x1", "be_done": True}
            fake_mt5.positions = [
                SimpleNamespace(
                    ticket=ticket,
                    symbol="XAUUSDc",
                    type=0,
                    volume=0.01,
                    price_open=3650.0,
                    sl=3650.6,
                    tp=3670.0,
                    time_msc=1700000000000,
                    comment="auto_x1",
                )
            ]
            none_dec = SimpleNamespace(
                action="NONE",
                new_sl=None,
                new_tp=None,
                note="",
                wants_partial=False,
                partial_volume=Decimal("0"),
                remaining_volume=Decimal("0.01"),
            )
            q1 = 1700000500000
            with patch("app.live_trading.mt5", fake_mt5), patch.object(svc, "_get_cached_15m_frame", return_value=pd.DataFrame()), patch.object(
                svc, "_opposing_htf_levels", return_value=[]
            ), patch("app.live_trading.decide_near_tp_action", return_value=none_dec) as mock_dec:
                svc.process_tick(Quote(symbol="XAUUSDc", bid=Decimal("3668.0"), ask=Decimal("3668.2"), time_msc=q1, cursor="c1"))
                svc.process_tick(Quote(symbol="XAUUSDc", bid=Decimal("3668.1"), ask=Decimal("3668.3"), time_msc=q1 + 2000, cursor="c2"))
                self.assertEqual(mock_dec.call_count, 1)
                self.assertEqual(svc._tp_ext_attempts.get(ticket), q1)

            ext_dec = SimpleNamespace(
                action="EXTEND",
                new_sl=Decimal("3660.00"),
                new_tp=Decimal("3680.00"),
                note="ext",
                wants_partial=False,
                partial_volume=Decimal("0"),
                remaining_volume=Decimal("0.01"),
                extension_levels=lambda _p: (Decimal("3660.00"), Decimal("3680.00"), "ext"),
            )
            fake_mt5.order_send_retcode = 10009
            q2 = q1 + 11000
            with patch("app.live_trading.mt5", fake_mt5), patch.object(svc, "_get_cached_15m_frame", return_value=pd.DataFrame()), patch.object(
                svc, "_opposing_htf_levels", return_value=[]
            ), patch("app.live_trading.decide_near_tp_action", return_value=ext_dec):
                svc.process_tick(Quote(symbol="XAUUSDc", bid=Decimal("3668.5"), ask=Decimal("3668.7"), time_msc=q2, cursor="c3"))
                self.assertEqual(svc._tp_ext_attempts.get(ticket), q2)


if __name__ == "__main__":
    unittest.main()

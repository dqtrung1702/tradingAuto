from __future__ import annotations

from datetime import datetime, timedelta, timezone
from decimal import Decimal
import json
from pathlib import Path
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import MagicMock, patch

from fastapi import FastAPI
from fastapi.testclient import TestClient
import pandas as pd

from app.boss_flow import BossFlowManager
from app.bridge_api import router as bridge_router
from app.config import Settings
from app.experimental_flows import ExperimentalFlowConfig
from app.flow_storage_identity import (
    assert_no_storage_collisions,
    resolve_flow_db_path,
    resolve_flow_storage_identity,
)
from app.ingestion import _resample_rates_frame
from app.lifecycle_contract import ACTION_EXTEND, NearTpDecision
from app.live_trading import LiveMT5TradingService
from app.map_plan_archive import MapPlanArchiveIndex, append_map_plan_snapshot
from app.ohlcv_store import ParquetOHLCVStore
from app.paper_api import PaperTradingService
from app.paper_store import PaperAutoState, PaperStore
from app.paper_trading import PaperPosition, PaperTradingError, Quote, SymbolSpec
from app.parquet_store import downsample_per_second_extremes
from app.smc_data_quality import filter_strategy_bars
from scripts import backtest_live_parity as btlp
from tools import agent_bus
from tools.parity_drift_audit import _load_news_windows_for_audit
from tools.radartrading_mcp import execute_mcp_tool


def _make_ohlcv_bars(start_iso: str, count: int, freq: str = "15min", base: float = 2500.0) -> pd.DataFrame:
    times = pd.date_range(start_iso, periods=count, freq=freq, tz="UTC")
    rows = []
    for i, ts in enumerate(times):
        o = base + (i % 4) * 0.5
        rows.append(
            {
                "datetime": ts,
                "open": o,
                "high": o + 2.0,
                "low": o - 2.0,
                "close": o + 0.5,
                "volume": 100.0,
                "volume_real": 0.0,
                "tick_count": 100,
            }
        )
    return pd.DataFrame(rows)


class _DummyMarketData:
    def __init__(self, ohlcv_dir: str, fetch_return: pd.DataFrame | None = None) -> None:
        self.settings = SimpleNamespace(ohlcv_dir=ohlcv_dir, symbol="XAUUSDc")
        self.fetch_calls: list[tuple[str, str, int]] = []
        self._fetch_return = fetch_return
        self.watchlist_symbols: list[str] = []
        self._spec = SymbolSpec(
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
            trade_calc_mode=0,
        )

    def get_symbol_spec(self, symbol: str) -> SymbolSpec:
        return self._spec

    def fetch_rates_sync(self, symbol: str, timeframe: str, count: int = 65) -> pd.DataFrame:
        self.fetch_calls.append((symbol, timeframe, count))
        return pd.DataFrame() if self._fetch_return is None else self._fetch_return.copy()

    def set_watchlist(self, symbols: list[str]) -> None:
        self.watchlist_symbols = list(symbols)

    def get_latest_quote(self, symbol: str) -> Quote | None:
        return None


class PaperApiDeepAuditTests(unittest.TestCase):
    def _build_service(self, tmp: str, fetch_return: pd.DataFrame | None = None) -> tuple[PaperTradingService, PaperStore, _DummyMarketData]:
        db_path = Path(tmp) / "paper_trading.sqlite3"
        ohlcv_dir = str(Path(tmp) / "ohlcv")
        store = PaperStore(db_path)
        store.initialize()
        md = _DummyMarketData(ohlcv_dir, fetch_return=fetch_return)
        svc = PaperTradingService(store=store, market_data=md)
        svc._specs["xauusdc"] = md._spec
        return svc, store, md

    def test_process_tick_uses_live_flag_for_sl_tp_exit_buy_and_sell(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            svc, store, _ = self._build_service(tmp)
            pos_buy = PaperPosition(
                position_id="pos-buy-live",
                symbol="XAUUSDc",
                side="buy",
                volume=Decimal("0.10"),
                entry_price=Decimal("2500.00"),
                stop_loss=Decimal("2490.00"),
                take_profit=Decimal("2520.00"),
                opened_at_msc=1_700_000_000_000,
                margin_used=Decimal("10.00"),
            )
            store.open_position(pos_buy, origin="auto_x1")
            live_flags: list[bool] = []

            def _record_ccy(currency: str, as_of_msc: int, *, live: bool) -> Decimal:
                live_flags.append(live)
                return Decimal("1")

            with patch.object(svc, "_currency_to_account", side_effect=_record_ccy), patch.object(
                svc, "_notify_position_closed"
            ):
                svc.process_tick(
                    Quote(
                        symbol="XAUUSDc",
                        time_msc=1_700_000_010_000,
                        bid=Decimal("2489.50"),
                        ask=Decimal("2489.80"),
                        cursor=1_700_000_010_000,
                    ),
                    is_replay=False,
                )
            self.assertEqual(live_flags, [True])
            self.assertEqual(store.get_open_positions(), [])

            pos_sell = PaperPosition(
                position_id="pos-sell-replay",
                symbol="XAUUSDc",
                side="sell",
                volume=Decimal("0.10"),
                entry_price=Decimal("2500.00"),
                stop_loss=Decimal("2510.00"),
                take_profit=Decimal("2480.00"),
                opened_at_msc=1_700_000_020_000,
                margin_used=Decimal("10.00"),
            )
            store.open_position(pos_sell, origin="auto_x1")
            live_flags.clear()
            with patch.object(svc, "_currency_to_account", side_effect=_record_ccy), patch.object(
                svc, "_notify_position_closed"
            ):
                svc.process_tick(
                    Quote(
                        symbol="XAUUSDc",
                        time_msc=1_700_000_030_000,
                        bid=Decimal("2479.50"),
                        ask=Decimal("2479.80"),
                        cursor=1_700_000_030_000,
                    ),
                    is_replay=True,
                )
            self.assertEqual(live_flags, [False])
            self.assertEqual(store.get_open_positions(), [])

    def test_process_tick_partial_close_uses_live_flag_matching_is_replay(self) -> None:
        for is_replay_flag, expected_live in ((False, True), (True, False)):
            with tempfile.TemporaryDirectory() as tmp:
                svc, store, _ = self._build_service(tmp)
                pos = PaperPosition(
                    position_id=f"pos-part-{is_replay_flag}",
                    symbol="XAUUSDc",
                    side="buy",
                    volume=Decimal("0.10"),
                    entry_price=Decimal("2500.00"),
                    stop_loss=Decimal("2490.00"),
                    take_profit=Decimal("2520.00"),
                    opened_at_msc=1_700_000_000_000,
                    margin_used=Decimal("10.00"),
                )
                store.open_position(pos, origin="auto_x1")
                live_flags: list[bool] = []

                def _record_ccy(
                    currency: str,
                    as_of_msc: int,
                    *,
                    live: bool,
                    _flags: list[bool] = live_flags,
                ) -> Decimal:
                    _flags.append(live)
                    return Decimal("1")

                decision = NearTpDecision(
                    action=ACTION_EXTEND,
                    new_sl=Decimal("2505.00"),
                    new_tp=Decimal("2530.00"),
                    note="extend",
                    partial_volume=Decimal("0.05"),
                    remaining_volume=Decimal("0.05"),
                    post_partial_sl=Decimal("2505.00"),
                    post_partial_tp=Decimal("2530.00"),
                    post_partial_note="extend",
                )
                dummy_frame = _make_ohlcv_bars("2026-06-01T00:00:00Z", 20, "15min")
                with patch.object(svc, "_currency_to_account", side_effect=_record_ccy), patch.object(
                    svc, "_get_paper_momentum_frame", return_value=dummy_frame
                ), patch("app.lifecycle_contract.decide_near_tp_action", return_value=decision), patch(
                    "app.notifier.notify_tp_extended"
                ):
                    svc.process_tick(
                        Quote(
                            symbol="XAUUSDc",
                            time_msc=1_700_000_050_000,
                            bid=Decimal("2518.00"),
                            ask=Decimal("2518.30"),
                            cursor=1_700_000_050_000,
                        ),
                        is_replay=is_replay_flag,
                    )
                self.assertEqual(live_flags, [expected_live])

    def test_get_paper_momentum_frame_refreshes_stale_disk_and_blocks_unclosed_lookahead(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            ohlcv_dir = str(Path(tmp) / "ohlcv")
            ohlcv_store = ParquetOHLCVStore(ohlcv_dir)
            stale_df = _make_ohlcv_bars("2026-06-01T00:00:00Z", 20, "15min")
            ohlcv_store.save_frame("15min", "XAUUSDc", stale_df)

            fresh_df = _make_ohlcv_bars("2026-06-01T06:00:00Z", 20, "15min")
            svc, _, md = self._build_service(tmp, fetch_return=fresh_df)
            ref_ts = pd.Timestamp("2026-06-01T10:50:00Z")
            frame = svc._get_paper_momentum_frame(
                "XAUUSDc",
                origin="manual",
                ref_time_msc=int(ref_ts.timestamp() * 1000),
            )
            self.assertEqual(len(md.fetch_calls), 1)
            self.assertIsNotNone(frame)
            self.assertEqual(len(frame), 19)
            max_end = pd.to_datetime(frame["datetime"], utc=True).max() + pd.Timedelta(minutes=15)
            self.assertLessEqual(max_end, ref_ts)

    def test_get_paper_momentum_frame_fails_closed_when_closed_bars_below_14(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            ohlcv_dir = str(Path(tmp) / "ohlcv")
            ohlcv_store = ParquetOHLCVStore(ohlcv_dir)
            disk_df = _make_ohlcv_bars("2026-06-01T00:00:00Z", 15, "15min")
            ohlcv_store.save_frame("15min", "XAUUSDc", disk_df)

            svc, _, md = self._build_service(tmp, fetch_return=pd.DataFrame())
            ref_ts = pd.Timestamp("2026-06-01T03:20:00Z")
            frame = svc._get_paper_momentum_frame(
                "XAUUSDc",
                origin="manual",
                ref_time_msc=int(ref_ts.timestamp() * 1000),
            )
            self.assertGreaterEqual(len(md.fetch_calls), 1)
            self.assertIsNone(frame)


class LiveTradingDeepAuditTests(unittest.TestCase):
    def _build_executor(self, tmp: str, fetch_return: pd.DataFrame | None = None) -> tuple[LiveMT5TradingService, PaperStore, _DummyMarketData]:
        db_path = Path(tmp) / "live_trading.sqlite3"
        ohlcv_dir = str(Path(tmp) / "ohlcv")
        store = PaperStore(db_path)
        store.initialize()
        md = _DummyMarketData(ohlcv_dir, fetch_return=fetch_return)
        settings = Settings(paper_db_path=str(db_path), ohlcv_dir=ohlcv_dir)
        executor = LiveMT5TradingService(market_data=md, settings=settings, store=store)
        executor._specs["xauusdc"] = md._spec
        return executor, store, md

    def test_send_mt5_market_order_does_not_retry_on_10012_or_10031(self) -> None:
        for retcode in (10012, 10031):
            with tempfile.TemporaryDirectory() as tmp:
                executor, _, _ = self._build_executor(tmp)
                fake_mt5 = MagicMock()
                fake_mt5.TRADE_ACTION_DEAL = 1
                fake_mt5.ORDER_TYPE_BUY = 0
                fake_mt5.ORDER_TYPE_SELL = 1
                fake_mt5.ORDER_TIME_GTC = 0
                fake_mt5.TRADE_RETCODE_DONE = 10009
                fake_mt5.TRADE_RETCODE_DONE_PARTIAL = 10010
                fake_mt5.order_send.return_value = SimpleNamespace(retcode=retcode, comment="fatal")
                with patch("app.live_trading.mt5", fake_mt5), patch.object(
                    executor, "_get_filling_mode", return_value=1
                ):
                    with self.assertRaises(PaperTradingError):
                        executor._send_mt5_market_order(
                            symbol="XAUUSDc",
                            side="buy",
                            volume=Decimal("0.10"),
                            entry=Decimal("2500.00"),
                            snapped_sl=Decimal("2490.00"),
                            snapped_tp=Decimal("2520.00"),
                            origin="auto_x1",
                        )
                self.assertEqual(fake_mt5.order_send.call_count, 1)

    def test_send_mt5_market_order_retries_on_10004_and_10020_buy_and_sell(self) -> None:
        cases = [
            ("buy", 10004, Decimal("2500.00"), Decimal("2490.00"), Decimal("2520.00"), SimpleNamespace(ask=2501.0, bid=2500.7), 2501.0),
            ("sell", 10020, Decimal("2500.00"), Decimal("2510.00"), Decimal("2480.00"), SimpleNamespace(ask=2499.3, bid=2499.0), 2499.0),
        ]
        for side, transient_code, entry, sl, tp, tick_obj, expected_retry_px in cases:
            with tempfile.TemporaryDirectory() as tmp:
                executor, store, _ = self._build_executor(tmp)
                fake_mt5 = MagicMock()
                fake_mt5.TRADE_ACTION_DEAL = 1
                fake_mt5.ORDER_TYPE_BUY = 0
                fake_mt5.ORDER_TYPE_SELL = 1
                fake_mt5.ORDER_TIME_GTC = 0
                fake_mt5.TRADE_RETCODE_DONE = 10009
                fake_mt5.TRADE_RETCODE_DONE_PARTIAL = 10010
                fake_mt5.symbol_info_tick.return_value = tick_obj
                sent_prices: list[float] = []

                def _order_send(
                    req: dict,
                    _prices: list[float] = sent_prices,
                    _code: int = transient_code,
                ) -> SimpleNamespace:
                    _prices.append(float(req["price"]))
                    if len(_prices) == 1:
                        return SimpleNamespace(retcode=_code, comment="requote")
                    return SimpleNamespace(retcode=10009, order=991001, volume=0.10, price=req["price"], comment="done")

                fake_mt5.order_send.side_effect = _order_send
                with patch("app.live_trading.mt5", fake_mt5), patch.object(
                    executor, "_get_filling_mode", return_value=1
                ), patch("app.live_trading.time.sleep"), patch("app.live_trading.notify_position_opened"):
                    pos = executor._send_mt5_market_order(
                        symbol="XAUUSDc",
                        side=side,
                        volume=Decimal("0.10"),
                        entry=entry,
                        snapped_sl=sl,
                        snapped_tp=tp,
                        origin="auto_x1",
                        now_msc_override=1_700_000_000_000,
                    )
                self.assertEqual(fake_mt5.order_send.call_count, 2)
                self.assertAlmostEqual(sent_prices[1], expected_retry_px, places=3)
                self.assertEqual(pos.position_id, "991001")
                self.assertEqual(len(store.get_open_positions()), 1)

    def test_send_mt5_market_order_accepts_10010_done_partial_and_persists_result_volume(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            executor, store, _ = self._build_executor(tmp)
            fake_mt5 = MagicMock()
            fake_mt5.TRADE_ACTION_DEAL = 1
            fake_mt5.ORDER_TYPE_BUY = 0
            fake_mt5.ORDER_TYPE_SELL = 1
            fake_mt5.ORDER_TIME_GTC = 0
            fake_mt5.TRADE_RETCODE_DONE = 10009
            fake_mt5.TRADE_RETCODE_DONE_PARTIAL = 10010
            fake_mt5.order_send.return_value = SimpleNamespace(
                retcode=10010,
                order=778899,
                volume=0.04,
                price=2500.25,
                comment="partial",
            )
            with patch("app.live_trading.mt5", fake_mt5), patch.object(
                executor, "_get_filling_mode", return_value=1
            ), patch("app.live_trading.notify_position_opened"):
                pos = executor._send_mt5_market_order(
                    symbol="XAUUSDc",
                    side="buy",
                    volume=Decimal("0.10"),
                    entry=Decimal("2500.00"),
                    snapped_sl=Decimal("2490.00"),
                    snapped_tp=Decimal("2520.00"),
                    origin="auto_x1",
                    now_msc_override=1_700_000_000_000,
                )
            self.assertEqual(pos.volume, Decimal("0.04"))
            saved = store.get_open_positions()
            self.assertEqual(len(saved), 1)
            self.assertEqual(saved[0].volume, Decimal("0.04"))

    def test_has_closing_deal_and_summarize_closed_deals_sort_and_include_entry_costs(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            executor, _, _ = self._build_executor(tmp)
            pos = PaperPosition(
                position_id="555111",
                symbol="XAUUSDc",
                side="buy",
                volume=Decimal("0.10"),
                entry_price=Decimal("2500.00"),
                stop_loss=Decimal("2490.00"),
                take_profit=Decimal("2520.00"),
                opened_at_msc=1_700_000_000_000,
                margin_used=Decimal("0"),
            )
            deal_in = SimpleNamespace(
                entry=0,
                time_msc=1_700_000_000_000,
                price=2500.0,
                volume=0.10,
                profit=0.0,
                commission=-1.50,
                swap=-0.50,
                fee=-0.25,
                reason=3,
            )
            deal_out_1 = SimpleNamespace(
                entry=1,
                time_msc=1_700_000_060_000,
                price=2510.0,
                volume=0.04,
                profit=4.0,
                commission=-0.40,
                swap=0.0,
                fee=0.0,
                reason=3,
            )
            deal_out_2 = SimpleNamespace(
                entry=1,
                time_msc=1_700_000_120_000,
                price=2520.0,
                volume=0.06,
                profit=12.0,
                commission=-0.60,
                swap=-0.25,
                fee=0.0,
                reason=5,
            )
            unsorted_deals = [deal_out_2, deal_in, deal_out_1]
            self.assertTrue(LiveMT5TradingService._has_closing_deal(unsorted_deals))
            self.assertFalse(LiveMT5TradingService._has_closing_deal([deal_in, deal_in]))
            self.assertFalse(LiveMT5TradingService._has_closing_deal([deal_in]))

            with patch.object(executor, "_convert_deal_profit_to_usd", side_effect=lambda x: x):
                exit_px, realized_pnl, closed_at_msc, reason, total_vol = executor._summarize_closed_deals(
                    unsorted_deals,
                    pos,
                )
            self.assertEqual(closed_at_msc, 1_700_000_120_000)
            self.assertEqual(reason, "take_profit")
            self.assertEqual(exit_px, Decimal("2516.00000"))
            self.assertEqual(realized_pnl, Decimal("12.50"))
            self.assertEqual(total_vol, Decimal("0.10"))

            untagged_in = SimpleNamespace(
                time_msc=1_700_000_000_000,
                price=2500.0,
                volume=0.10,
                profit=0.0,
                commission=-2.0,
                swap=0.0,
                fee=0.0,
                reason=3,
            )
            untagged_out = SimpleNamespace(
                time_msc=1_700_000_090_000,
                price=2490.0,
                volume=0.10,
                profit=-10.0,
                commission=-1.0,
                swap=0.0,
                fee=0.0,
                reason=4,
            )
            with patch.object(executor, "_convert_deal_profit_to_usd", side_effect=lambda x: x):
                exit_px2, realized_pnl2, closed_at_msc2, reason2, _ = executor._summarize_closed_deals(
                    [untagged_out, untagged_in],
                    pos,
                )
            self.assertEqual(exit_px2, Decimal("2490.0"))
            self.assertEqual(realized_pnl2, Decimal("-13.0"))
            self.assertEqual(closed_at_msc2, 1_700_000_090_000)
            self.assertEqual(reason2, "stop_loss")

    def test_get_cached_15m_frame_refreshes_stale_disk_and_fails_closed_below_14(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            ohlcv_dir = str(Path(tmp) / "ohlcv")
            ohlcv_store = ParquetOHLCVStore(ohlcv_dir)
            stale_df = _make_ohlcv_bars("2026-06-01T00:00:00Z", 20, "15min")
            ohlcv_store.save_frame("15min", "XAUUSDc", stale_df)

            fresh_df = _make_ohlcv_bars("2026-06-01T06:00:00Z", 20, "15min")
            executor, _, md = self._build_executor(tmp, fetch_return=fresh_df)
            ref_ts = pd.Timestamp("2026-06-01T10:50:00Z")
            frame = executor._get_cached_15m_frame(
                "XAUUSDc",
                origin="manual",
                ref_time_msc=int(ref_ts.timestamp() * 1000),
            )
            self.assertEqual(len(md.fetch_calls), 1)
            self.assertIsNotNone(frame)
            self.assertEqual(len(frame), 19)

        with tempfile.TemporaryDirectory() as tmp:
            ohlcv_dir = str(Path(tmp) / "ohlcv")
            ohlcv_store = ParquetOHLCVStore(ohlcv_dir)
            short_df = _make_ohlcv_bars("2026-06-01T00:00:00Z", 15, "15min")
            ohlcv_store.save_frame("15min", "XAUUSDc", short_df)

            executor, _, md = self._build_executor(tmp, fetch_return=pd.DataFrame())
            ref_ts = pd.Timestamp("2026-06-01T03:20:00Z")
            frame = executor._get_cached_15m_frame(
                "XAUUSDc",
                origin="manual",
                ref_time_msc=int(ref_ts.timestamp() * 1000),
            )
            self.assertGreaterEqual(len(md.fetch_calls), 1)
            self.assertIsNone(frame)


class FlowStorageIdentityDeepAuditTests(unittest.TestCase):
    def test_non_core_smc_poi_stack_and_sfp_do_not_fallback_to_legacy_db(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            data_dir = Path(tmp)
            legacy_l1 = data_dir / "l1_xauusdc_paper_trading.sqlite3"
            legacy_l2 = data_dir / "l2_xauusdc_paper_trading.sqlite3"
            legacy_l1.write_bytes(b"")
            legacy_l2.write_bytes(b"")

            cfgs = [
                ExperimentalFlowConfig(
                    flow_id="X1",
                    name="Core L1",
                    symbol="XAUUSDc",
                    trigger_tf="3min",
                    setup_tf="15min",
                    macro_tf="1h",
                    poi_kind="smc_poi_stack",
                    db_path="data/xau_x1_paper_trading.sqlite3",
                ),
                ExperimentalFlowConfig(
                    flow_id="X5",
                    name="Exp POI Stack",
                    symbol="XAUUSDc",
                    trigger_tf="5min",
                    setup_tf="15min",
                    macro_tf="1h",
                    poi_kind="smc_poi_stack",
                    db_path="data/xau_x5_paper_trading.sqlite3",
                ),
                ExperimentalFlowConfig(
                    flow_id="X6",
                    name="Exp SFP",
                    symbol="XAUUSDc",
                    trigger_tf="5min",
                    setup_tf="15min",
                    macro_tf="1h",
                    poi_kind="key_liquidity_sfp",
                    db_path="data/xau_x6_paper_trading.sqlite3",
                ),
            ]

            p_x5 = resolve_flow_db_path("XAUUSDc", "X5", data_dir, effective_configs=cfgs)
            p_x6 = resolve_flow_db_path("XAUUSDc", "X6", data_dir, effective_configs=cfgs)
            p_x1 = resolve_flow_db_path("XAUUSDc", "X1", data_dir, effective_configs=cfgs)

            self.assertEqual(p_x5, data_dir / "xau_x5_paper_trading.sqlite3")
            self.assertEqual(p_x6, data_dir / "xau_x6_paper_trading.sqlite3")
            self.assertEqual(p_x1, legacy_l1)

            identities = [
                resolve_flow_storage_identity("XAUUSDc", fid, data_dir, effective_configs=cfgs)
                for fid in ("X1", "X5", "X6")
            ]
            assert_no_storage_collisions([ident for ident in identities if ident is not None])


class SmcDataQualityDeepAuditTests(unittest.TestCase):
    def test_flash_spike_after_session_break_is_flagged_while_pure_gap_is_exempt(self) -> None:
        base_times = list(pd.date_range("2026-06-01T00:00:00Z", periods=10, freq="15min", tz="UTC"))
        after_break_start = pd.Timestamp("2026-06-01T04:00:00Z")
        after_times = list(pd.date_range(after_break_start, periods=8, freq="15min", tz="UTC"))

        rows_pure_gap = []
        for ts in base_times:
            rows_pure_gap.append({"datetime": ts, "open": 2500.0, "high": 2502.0, "low": 2498.0, "close": 2500.0})
        for ts in after_times:
            rows_pure_gap.append({"datetime": ts, "open": 2650.0, "high": 2652.0, "low": 2648.0, "close": 2650.0})
        res_gap = filter_strategy_bars(pd.DataFrame(rows_pure_gap), "15min", min_clean_bars=5)
        self.assertTrue(res_gap.ready)
        self.assertEqual(res_gap.flagged_timestamps, ())
        self.assertEqual(len(res_gap.frame), 18)

        rows_spike = list(rows_pure_gap)
        rows_spike[10] = {
            "datetime": after_break_start,
            "open": 2650.0,
            "high": 2900.0,
            "low": 2648.0,
            "close": 2651.0,
        }
        res_spike = filter_strategy_bars(pd.DataFrame(rows_spike), "15min", min_clean_bars=5)
        self.assertIn(after_break_start, res_spike.flagged_timestamps)
        self.assertTrue(res_spike.ready)
        self.assertEqual(len(res_spike.frame), 7)

        rows_no_break_gap = []
        all_cont = list(pd.date_range("2026-06-01T00:00:00Z", periods=12, freq="15min", tz="UTC"))
        for i, ts in enumerate(all_cont):
            px = 2500.0 if i < 6 else 2650.0
            rows_no_break_gap.append({"datetime": ts, "open": px, "high": px + 2.0, "low": px - 2.0, "close": px})
        res_no_break = filter_strategy_bars(pd.DataFrame(rows_no_break_gap), "15min", min_clean_bars=5)
        self.assertIn(all_cont[6], res_no_break.flagged_timestamps)


class IngestionResampleDeepAuditTests(unittest.TestCase):
    def test_resample_rates_frame_drops_leading_incomplete_bucket_and_keeps_aligned(self) -> None:
        unaligned = _make_ohlcv_bars("2026-06-01T00:03:00Z", 5, "3min")
        res_unaligned = _resample_rates_frame(unaligned, "9min")
        self.assertEqual(len(res_unaligned), 1)
        self.assertEqual(pd.Timestamp(res_unaligned["datetime"].iloc[0]), pd.Timestamp("2026-06-01T00:09:00Z"))

        aligned = _make_ohlcv_bars("2026-06-01T00:00:00Z", 6, "3min")
        res_aligned = _resample_rates_frame(aligned, "9min")
        self.assertEqual(len(res_aligned), 2)
        self.assertEqual(pd.Timestamp(res_aligned["datetime"].iloc[0]), pd.Timestamp("2026-06-01T00:00:00Z"))
        self.assertEqual(pd.Timestamp(res_aligned["datetime"].iloc[1]), pd.Timestamp("2026-06-01T00:09:00Z"))

        single_bucket = _make_ohlcv_bars("2026-06-01T00:03:00Z", 2, "3min")
        res_single = _resample_rates_frame(single_bucket, "9min")
        self.assertEqual(len(res_single), 1)

        empty_df = aligned.iloc[0:0].copy()
        self.assertTrue(_resample_rates_frame(empty_df, "9min").empty)


class OhlcvStoreDeepAuditTests(unittest.TestCase):
    def test_merge_frame_first_write_deduplicates_max_bars_and_all_nat_fail_closed(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            store = ParquetOHLCVStore(tmp)
            all_nat = pd.DataFrame(
                [
                    {"datetime": "not-a-date", "open": 1.0, "high": 2.0, "low": 0.5, "close": 1.5},
                    {"datetime": None, "open": 1.0, "high": 2.0, "low": 0.5, "close": 1.5},
                ]
            )
            self.assertEqual(store.merge_frame("15min", "XAUUSDc", all_nat, max_bars=10), 0)
            self.assertFalse(Path(store._file_path("15min", "XAUUSDc", create=False)).exists())

            self.assertEqual(store.merge_frame("15min", "XAUUSDc", pd.DataFrame(), max_bars=10), 0)
            self.assertFalse(Path(store._file_path("15min", "XAUUSDc", create=False)).exists())

            base = _make_ohlcv_bars("2026-06-01T00:00:00Z", 8, "15min")
            dup_row = base.iloc[[7]].copy()
            dup_row["close"] = 9999.0
            shuffled = pd.concat([base.iloc[::-1], dup_row], ignore_index=True)
            written = store.merge_frame("15min", "XAUUSDc", shuffled, max_bars=5)
            self.assertEqual(written, 5)
            loaded = store.load_frame("15min", "XAUUSDc")
            self.assertEqual(len(loaded), 5)
            self.assertTrue(pd.to_datetime(loaded["datetime"], utc=True).is_monotonic_increasing)
            self.assertEqual(float(loaded["close"].iloc[-1]), 9999.0)


class ParquetStoreDownsampleDeepAuditTests(unittest.TestCase):
    def test_downsample_per_second_extremes_preserves_chronological_order(self) -> None:
        sec_base = 1_700_000_000_000
        ticks_high_first = [
            {"time_msc": sec_base + 100, "bid": 2510.0, "ask": 2510.2},
            {"time_msc": sec_base + 400, "bid": 2505.0, "ask": 2505.2},
            {"time_msc": sec_base + 800, "bid": 2490.0, "ask": 2490.2},
        ]
        out_hf = downsample_per_second_extremes(ticks_high_first)
        self.assertEqual(len(out_hf), 2)
        self.assertEqual(out_hf[0]["bid"], 2510.0)
        self.assertEqual(out_hf[1]["bid"], 2490.0)
        self.assertEqual(out_hf[0]["time_msc"], sec_base)
        self.assertEqual(out_hf[1]["time_msc"], sec_base + 1)

        ticks_low_first = [
            {"time_msc": sec_base + 100, "bid": 2490.0, "ask": 2490.2},
            {"time_msc": sec_base + 800, "bid": 2510.0, "ask": 2510.2},
        ]
        out_lf = downsample_per_second_extremes(ticks_low_first)
        self.assertEqual(len(out_lf), 2)
        self.assertEqual(out_lf[0]["bid"], 2490.0)
        self.assertEqual(out_lf[1]["bid"], 2510.0)

        out_single = downsample_per_second_extremes([{"time_msc": sec_base + 250, "bid": 2500.0, "ask": 2500.2}])
        self.assertEqual(len(out_single), 1)
        self.assertEqual(out_single[0]["time_msc"], sec_base)
        self.assertEqual(downsample_per_second_extremes([]), [])


class PaperStoreAutoStateDeepAuditTests(unittest.TestCase):
    def test_save_auto_state_preserves_explicit_zero_values(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            store = PaperStore(Path(tmp) / "paper_trading.sqlite3")
            store.initialize()
            zero_state = PaperAutoState(
                enabled=False,
                setup_json=None,
                baseline_date=None,
                baseline_equity=None,
                displacement_mult=0.0,
                buffer_atr_mult=0.0,
                max_penetration_atr=0.0,
                min_wick_body_ratio=0.0,
                eqh_tolerance_atr=0.0,
                l2_buffer_atr_mult=0.0,
                l2_min_penetration_atr=0.0,
                l2_primary_rr=0.0,
                l2_min_opposing_rr=0.0,
                l2_max_opposing_rr=0.0,
                l2_min_pool_score=0.0,
                primary_rr=0.0,
                max_chase_atr=0.0,
                max_mss_body_atr=0.0,
            )
            for sym in (None, "XAUUSDc"):
                store.save_auto_state(zero_state, symbol=sym)
                loaded = store.get_auto_state(symbol=sym)
                self.assertEqual(loaded.displacement_mult, 0.0)
                self.assertEqual(loaded.buffer_atr_mult, 0.0)
                self.assertEqual(loaded.max_penetration_atr, 0.0)
                self.assertEqual(loaded.min_wick_body_ratio, 0.0)
                self.assertEqual(loaded.eqh_tolerance_atr, 0.0)
                self.assertEqual(loaded.l2_buffer_atr_mult, 0.0)
                self.assertEqual(loaded.l2_min_penetration_atr, 0.0)
                self.assertEqual(loaded.l2_primary_rr, 0.0)
                self.assertEqual(loaded.l2_min_opposing_rr, 0.0)
                self.assertEqual(loaded.l2_max_opposing_rr, 0.0)
                self.assertEqual(loaded.l2_min_pool_score, 0.0)
                self.assertEqual(loaded.primary_rr, 0.0)
                self.assertEqual(loaded.max_chase_atr, 0.0)
                self.assertEqual(loaded.max_mss_body_atr, 0.0)


class MapPlanArchiveAndParityBucketDeepAuditTests(unittest.TestCase):
    def test_snapshot_pos_at_and_pit_cache_bucket_advance_at_00_05_utc(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            arch_dir = Path(tmp) / "map_plan_history"
            snap_1 = {
                "symbols": {
                    "XAUUSDc": {
                        "key_levels": [
                            {
                                "kind": "pdh",
                                "side": "sell",
                                "price": 2520.0,
                                "source_tf": "1d",
                                "base_score": 3.5,
                                "formed_at": "2026-05-31T23:00:00Z",
                            }
                        ]
                    }
                }
            }
            snap_2 = {
                "symbols": {
                    "XAUUSDc": {
                        "key_levels": [
                            {
                                "kind": "pdh",
                                "side": "sell",
                                "price": 2530.0,
                                "source_tf": "1d",
                                "base_score": 3.5,
                                "formed_at": "2026-06-01T00:00:00Z",
                            }
                        ]
                    }
                }
            }
            append_map_plan_snapshot(snap_1, archive_dir=arch_dir, source="test", snapshot_at_utc="2026-06-01T00:00:05Z")
            append_map_plan_snapshot(snap_2, archive_dir=arch_dir, source="test", snapshot_at_utc="2026-06-01T01:00:05Z")

            idx = MapPlanArchiveIndex("XAUUSDc", archive_dir=arch_dir)
            self.assertEqual(idx.snapshot_count, 2)
            self.assertEqual(idx.snapshot_pos_at(pd.Timestamp("2026-06-01T00:00:04Z")), -1)
            self.assertEqual(idx.snapshot_pos_at(pd.Timestamp("2026-06-01T00:00:05Z")), 0)
            self.assertEqual(idx.snapshot_pos_at(pd.Timestamp("2026-06-01T01:00:00Z")), 0)
            self.assertEqual(idx.snapshot_pos_at(pd.Timestamp("2026-06-01T01:00:05Z")), 1)
            self.assertEqual(idx.snapshot_pos_at(pd.Timestamp("2026-06-01T01:00:06Z")), 1)

            with patch.object(btlp, "_resolve_bt_archive_dir", return_value=arch_dir), patch.dict(
                btlp._MAP_ARCHIVE_CACHE, {}, clear=True
            ):
                b_before = btlp._pit_external_pool_cache_bucket("XAUUSDc", pd.Timestamp("2026-06-01T01:00:00Z"))
                b_after = btlp._pit_external_pool_cache_bucket("XAUUSDc", pd.Timestamp("2026-06-01T01:00:05Z"))
            self.assertEqual(b_before, 0)
            self.assertEqual(b_after, 1)
            self.assertNotEqual(b_before, b_after)


class AgentBusScorecardDeepAuditTests(unittest.TestCase):
    def test_boss_scorecard_handles_none_and_missing_total_score(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            paths = agent_bus.BusPaths(root)
            paths.boss_reviews.parent.mkdir(parents=True, exist_ok=True)
            now = datetime(2026, 6, 15, 12, 0, tzinfo=timezone.utc)
            recent_iso = (now - timedelta(days=1)).isoformat()
            rows = [
                {
                    "status": "ok",
                    "reviewed_at": recent_iso,
                    "flow_id": "X1",
                    "signal_id": "X1:pos-1",
                    "review": {"decision": "WAIT_SETUP", "total_score": None},
                },
                {
                    "status": "ok",
                    "reviewed_at": recent_iso,
                    "flow_id": "X2",
                    "signal_id": "X2:pos-2",
                    "review": {"decision": "NO_SETUP"},
                },
                {
                    "status": "ok",
                    "reviewed_at": recent_iso,
                    "flow_id": "X1",
                    "signal_id": "X1:pos-3",
                    "review": {"decision": "ENTER_NOW", "total_score": 84},
                },
            ]
            paths.boss_reviews.write_text("\n".join(json.dumps(r) for r in rows) + "\n", encoding="utf-8")

            sc = agent_bus._load_boss_scorecard(paths, now, days=30)
            self.assertIsNotNone(sc["global"])
            self.assertEqual(sc["global"]["reviews_30d"], 3)
            self.assertEqual(sc["global"]["avg_score"], 84.0)
            self.assertEqual(sc["global"]["max_score"], 84.0)
            self.assertEqual(len(sc["items"]), 3)
            self.assertIsNone(sc["items"][0]["score"])
            self.assertIsNone(sc["items"][1]["score"])
            self.assertEqual(sc["items"][2]["score"], 84.0)

            paths.boss_reviews.write_text(json.dumps(rows[0]) + "\n", encoding="utf-8")
            sc_none_only = agent_bus._load_boss_scorecard(paths, now, days=30)
            self.assertEqual(sc_none_only["global"]["avg_score"], 0.0)
            self.assertEqual(sc_none_only["global"]["max_score"], 0.0)


class RadartradingMcpDeepAuditTests(unittest.TestCase):
    def test_radartrading_run_backtest_fails_closed_when_until_vn_on_cache_miss(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            script = root / "scripts" / "backtest_live_parity.py"
            script.parent.mkdir(parents=True, exist_ok=True)
            script.write_text("print('noop')\n", encoding="utf-8")

            with patch("tools.radartrading_mcp.subprocess.run") as mock_sub:
                with self.assertRaises(ValueError) as ctx1:
                    execute_mcp_tool(
                        "radartrading_run_backtest",
                        {"flows": "X1", "days": 7, "until_vn": "2026-06-01 12:00:00", "reuse_cached_manifest": False},
                        root_dir=root,
                    )
                self.assertIn("until_vn", str(ctx1.exception))
                mock_sub.assert_not_called()

                with patch("tools.agent_bus.find_cached_manifest", return_value=None):
                    with self.assertRaises(ValueError) as ctx2:
                        execute_mcp_tool(
                            "radartrading_run_backtest",
                            {"flows": "X1", "days": 7, "until_vn": "2026-06-01 12:00:00", "reuse_cached_manifest": True},
                            root_dir=root,
                        )
                self.assertIn("until_vn", str(ctx2.exception))
                mock_sub.assert_not_called()


class ParityDriftAuditNewsWindowsDeepAuditTests(unittest.TestCase):
    def test_load_news_windows_for_audit_loads_parquet_and_skips_thin_and_disabled(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            data_dir = Path(tmp)
            pq_path = data_dir / "map_plan_history" / "news_windows.parquet"
            pq_path.parent.mkdir(parents=True, exist_ok=True)
            df = pd.DataFrame(
                [
                    {
                        "window_type": "news",
                        "enabled": True,
                        "title": "US CPI",
                        "currencies": "USD",
                        "symbols": "",
                        "start_utc": "2026-06-01T12:15:00Z",
                        "end_utc": "2026-06-01T13:00:00Z",
                    },
                    {
                        "window_type": "thin",
                        "enabled": True,
                        "title": "Bank Holiday",
                        "currencies": "USD",
                        "symbols": "",
                        "start_utc": "2026-06-02T00:00:00Z",
                        "end_utc": "2026-06-02T23:59:00Z",
                    },
                    {
                        "window_type": "thin_liquidity",
                        "enabled": True,
                        "title": "Thin Asia",
                        "currencies": "ALL",
                        "symbols": "",
                        "start_utc": "2026-06-03T00:00:00Z",
                        "end_utc": "2026-06-03T02:00:00Z",
                    },
                    {
                        "window_type": "news",
                        "enabled": False,
                        "title": "Disabled NFP",
                        "currencies": "USD",
                        "symbols": "",
                        "start_utc": "2026-06-05T12:15:00Z",
                        "end_utc": "2026-06-05T13:00:00Z",
                    },
                ]
            )
            df.to_parquet(pq_path, index=False)

            windows = _load_news_windows_for_audit(data_dir, {})
            self.assertEqual(len(windows), 1)
            self.assertEqual(windows[0]["title"], "US CPI")
            self.assertIn("USD", windows[0]["currencies"])

            pq_path.write_bytes(b"corrupt-parquet")
            self.assertEqual(_load_news_windows_for_audit(data_dir, {}), [])


class BridgeApiL2TimeframesDeepAuditTests(unittest.TestCase):
    def test_bridge_rejects_inverted_l2_timeframes_and_accepts_valid_order(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            db_path = root / "data" / "paper_trading.sqlite3"
            db_path.parent.mkdir(parents=True, exist_ok=True)
            store = PaperStore(db_path)
            store.initialize()

            test_app = FastAPI()
            test_app.state.paper_store = store
            test_app.state.root_dir = root
            test_app.include_router(bridge_router)
            client = TestClient(test_app)

            r_eq = client.post(
                "/api/bridge/smc-params",
                json={"symbol": "XAUUSDc", "l2_trigger_tf": "15min", "l2_setup_tf": "15min", "l2_macro_tf": "1h"},
            )
            self.assertEqual(r_eq.status_code, 400)

            r_gt = client.post(
                "/api/bridge/smc-params",
                json={"symbol": "XAUUSDc", "l2_trigger_tf": "30min", "l2_setup_tf": "15min", "l2_macro_tf": "1h"},
            )
            self.assertEqual(r_gt.status_code, 400)

            r_macro = client.post(
                "/api/bridge/smc-params",
                json={"symbol": "XAUUSDc", "l2_trigger_tf": "5min", "l2_setup_tf": "4h", "l2_macro_tf": "1h"},
            )
            self.assertEqual(r_macro.status_code, 400)

            r_partial = client.post(
                "/api/bridge/smc-params",
                json={"symbol": "XAUUSDc", "l2_trigger_tf": "15min"},
            )
            self.assertEqual(r_partial.status_code, 400)

            r_ok = client.post(
                "/api/bridge/smc-params",
                json={"symbol": "XAUUSDc", "l2_trigger_tf": "5min", "l2_setup_tf": "15min", "l2_macro_tf": "1h"},
            )
            self.assertEqual(r_ok.status_code, 200)
            self.assertEqual(r_ok.json()["new"]["l2_trigger_tf"], "5min")

            r_ok_eq_macro = client.post(
                "/api/bridge/smc-params",
                json={"symbol": "XAUUSDc", "l2_trigger_tf": "15min", "l2_setup_tf": "1h", "l2_macro_tf": "1h"},
            )
            self.assertEqual(r_ok_eq_macro.status_code, 200)


class BossFlowExecutionNewsBlackoutDeepAuditTests(unittest.TestCase):
    def _build_manager(self, tmp: str, *, live_mode: bool) -> BossFlowManager:
        db_path = Path(tmp) / "boss_paper.sqlite3"
        store = PaperStore(db_path)
        store.initialize()
        settings = Settings(paper_db_path=str(db_path), ohlcv_dir=str(Path(tmp) / "ohlcv"))
        svc = PaperTradingService(store=store, market_data=_DummyMarketData(str(Path(tmp) / "ohlcv")))
        mgr = BossFlowManager(
            settings=settings,
            market_data=svc.market_data,
            data_dir=Path(tmp),
            live_executor=MagicMock(),
        )
        mgr._config["execute_entries"] = True
        mgr._config["live_mode"] = live_mode
        mgr._config["min_score"] = 70
        mgr._config["max_open_per_symbol"] = 2
        return mgr

    def test_execute_boss_entry_blocks_on_news_blackout_in_paper_and_live(self) -> None:
        payload = {
            "symbol": "XAUUSDc",
            "as_of": "2026-06-01T12:30:00Z",
            "current_price": {"bid": 2500.0, "ask": 2500.3, "round_trip_cost": 0.3},
        }
        review = {
            "decision": "ENTER_NOW",
            "total_score": 85,
            "setup": {"side": "buy", "stop_loss": 2490.0, "take_profit": 2525.0},
        }
        for live_mode in (False, True):
            with tempfile.TemporaryDirectory() as tmp:
                mgr = self._build_manager(tmp, live_mode=live_mode)
                with patch.object(mgr, "_count_open_for_symbol", return_value=0), patch(
                    "app.liquidity_context.check_news_blackout", return_value="FOMC Rate Decision"
                ):
                    res = mgr._execute_boss_entry(payload, review)
                self.assertFalse(res["executed"])
                self.assertIn("news_blackout: FOMC Rate Decision", res["reason"])

    def test_execute_boss_entry_fails_closed_on_exception_when_live_mode_true(self) -> None:
        payload = {
            "symbol": "XAUUSDc",
            "as_of": "2026-06-01T12:30:00Z",
            "current_price": {"bid": 2500.0, "ask": 2500.3, "round_trip_cost": 0.3},
        }
        review_no_setup = {
            "decision": "ENTER_NOW",
            "total_score": 85,
        }
        with tempfile.TemporaryDirectory() as tmp:
            mgr_live = self._build_manager(tmp, live_mode=True)
            with patch.object(mgr_live, "_count_open_for_symbol", return_value=0), patch(
                "app.liquidity_context.check_news_blackout", side_effect=RuntimeError("calendar_corrupt")
            ):
                res_live = mgr_live._execute_boss_entry(payload, review_no_setup)
            self.assertFalse(res_live["executed"])
            self.assertIn("news_blackout_check_error", res_live["reason"])
            self.assertIn("calendar_corrupt", res_live["reason"])

        with tempfile.TemporaryDirectory() as tmp:
            mgr_paper = self._build_manager(tmp, live_mode=False)
            with patch.object(mgr_paper, "_count_open_for_symbol", return_value=0), patch(
                "app.liquidity_context.check_news_blackout", side_effect=RuntimeError("calendar_corrupt")
            ):
                res_paper = mgr_paper._execute_boss_entry(payload, review_no_setup)
            self.assertFalse(res_paper["executed"])
            self.assertEqual(res_paper["reason"], "missing_ai_setup")


class SmcStrategyBacktestFirstFixesTests(unittest.TestCase):
    def test_pwh_pwl_prefers_macro_frame_over_setup_frame(self) -> None:
        from app.smc_strategy import find_liquidity_pools

        macro_prev = pd.date_range("2026-06-08 00:00:00", periods=30, freq="4h", tz="UTC")
        macro_curr = pd.date_range("2026-06-15 00:00:00", periods=5, freq="4h", tz="UTC")
        macro_dts = macro_prev.append(macro_curr)
        macro_df = pd.DataFrame(
            {
                "datetime": macro_dts,
                "open": [2500.0] * len(macro_dts),
                "high": [2550.0] * len(macro_prev) + [2510.0] * len(macro_curr),
                "low": [2450.0] * len(macro_prev) + [2490.0] * len(macro_curr),
                "close": [2500.0] * len(macro_dts),
            }
        )
        setup_prev = pd.date_range("2026-06-14 18:00:00", periods=25, freq="9min", tz="UTC")
        setup_curr = pd.date_range("2026-06-15 00:00:00", periods=10, freq="9min", tz="UTC")
        setup_dts = setup_prev.append(setup_curr)
        setup_df = pd.DataFrame(
            {
                "datetime": setup_dts,
                "open": [2500.0] * len(setup_dts),
                "high": [2515.0] * len(setup_prev) + [2510.0] * len(setup_curr),
                "low": [2485.0] * len(setup_prev) + [2490.0] * len(setup_curr),
                "close": [2500.0] * len(setup_dts),
            }
        )
        trig_dts = pd.date_range("2026-06-15 00:00:00", periods=30, freq="3min", tz="UTC")
        trig_df = pd.DataFrame(
            {
                "datetime": trig_dts,
                "open": [2500.0] * len(trig_dts),
                "high": [2505.0] * len(trig_dts),
                "low": [2495.0] * len(trig_dts),
                "close": [2500.0] * len(trig_dts),
            }
        )
        pools = find_liquidity_pools(trig_df, setup_frame=setup_df, macro_frame=macro_df)
        pwh = [p for p in pools if p.kind == "pwh"]
        pwl = [p for p in pools if p.kind == "pwl"]
        self.assertTrue(pwh)
        self.assertTrue(pwl)
        self.assertAlmostEqual(pwh[0].price, 2550.0, places=2)
        self.assertAlmostEqual(pwl[0].price, 2450.0, places=2)

    def test_silver_bullet_monday_ldn_ignores_friday_bars(self) -> None:
        from app.smc_strategy import find_silver_bullet_zones

        fri_dts = pd.date_range("2026-06-12 23:00:00", periods=12, freq="5min", tz="UTC")
        sun_dts = pd.date_range("2026-06-14 22:00:00", periods=60, freq="5min", tz="UTC")
        mon_dts = pd.date_range("2026-06-15 03:00:00", periods=55, freq="5min", tz="UTC")
        all_dts = fri_dts.append(sun_dts).append(mon_dts)
        rows = []
        for dt in all_dts:
            if dt in fri_dts:
                rows.append((2500.0, 2600.0, 2400.0, 2500.0))
            else:
                rows.append((2500.0, 2502.0, 2498.0, 2500.0))
        rows[-10] = (2500.0, 2503.5, 2499.0, 2500.5)
        rows[-4] = (2500.0, 2501.0, 2496.5, 2500.5)
        rows[-3] = (2500.5, 2502.0, 2500.0, 2501.8)
        rows[-2] = (2501.8, 2506.0, 2501.5, 2505.5)
        rows[-1] = (2505.5, 2510.0, 2504.5, 2509.5)
        trig_df = pd.DataFrame(
            {
                "datetime": all_dts,
                "open": [r[0] for r in rows],
                "high": [r[1] for r in rows],
                "low": [r[2] for r in rows],
                "close": [r[3] for r in rows],
            }
        )
        setup_dts = pd.date_range("2026-06-13 00:00:00", periods=20, freq="1h", tz="UTC")
        setup_df = pd.DataFrame(
            {
                "datetime": setup_dts,
                "open": [2500.0] * len(setup_dts),
                "high": [2505.0] * len(setup_dts),
                "low": [2495.0] * len(setup_dts),
                "close": [2500.0] * len(setup_dts),
            }
        )
        bc_mon_ldn = pd.Timestamp("2026-06-15 07:35:00", tz="UTC")
        zones, kz, _ = find_silver_bullet_zones(
            trig_df,
            setup_df,
            "buy",
            bar_close_utc=bc_mon_ldn,
            trigger_delta=pd.Timedelta(minutes=5),
        )
        self.assertEqual(kz, "LDN")
        self.assertTrue(len(zones) >= 1)


if __name__ == "__main__":
    unittest.main()

from __future__ import annotations

from dataclasses import replace
from datetime import datetime, timedelta, timezone
from decimal import Decimal as D
import json
from pathlib import Path
import tempfile
import threading
from types import SimpleNamespace
import unittest
from unittest.mock import MagicMock, patch

import pandas as pd

from app import analyzer, econ_calendar, lifecycle_contract as lc
from app.boss_flow import build_signal_review_payload
from app.config import Settings
from app.experimental_flows import DEFAULT_EXPERIMENTAL_FLOWS, ExperimentalFlowRunner
from app.live_trading import LiveMT5TradingService
from app.paper_api import PaperTradingService
from app.paper_store import PaperPosition, PaperStore, PaperTrade
from app.paper_trading import PaperTradingError, Quote, SymbolSpec
from app.routine_state import resolve_trade_flow_id
from app.smc_strategy import LiquidityPool, SMCZone
from app.trading_report import _estimate_r, _resolve_live_flow_id, build_symbol_trading_report
from scripts import backtest_live_parity as blp, purge_old_data, tuning_common
from tools import parity_drift_audit as pda
from tools.radartrading_ops import roster_ssot


def _make_momentum_15m(*, bullish: bool, strong: bool, center: float = 27640.0, scale: float = 1.0) -> pd.DataFrame:
    rows = []
    sign = 1.0 if bullish else -1.0
    base = center - sign * 40.0 * scale
    for i in range(16):
        step = sign * i * 2.0 * scale
        o = base + step
        c = o + sign * 2.5 * scale
        h = max(o, c) + 0.6 * scale
        low = min(o, c) - 0.6 * scale
        if i == 15:
            if strong:
                o = center + sign * 20.0 * scale
                c = center + sign * 44.0 * scale
                h = max(o, c) + 0.5 * scale
                low = min(o, c) - 0.5 * scale
            else:
                o = center + sign * 36.0 * scale
                c = center + sign * 36.5 * scale
                if bullish:
                    h = center + 50.5 * scale
                    low = center + 35.0 * scale
                else:
                    h = center - 35.0 * scale
                    low = center - 50.5 * scale
        rows.append(
            {
                "datetime": pd.Timestamp("2026-12-22T06:00:00Z") + pd.Timedelta(minutes=15 * i),
                "open": o,
                "high": h,
                "low": low,
                "close": c,
            }
        )
    return pd.DataFrame(rows)


def _xau_spec() -> SymbolSpec:
    return SymbolSpec(
        symbol="XAUUSDc",
        digits=2,
        tick_size=D("0.01"),
        contract_size=D("100"),
        volume_min=D("0.01"),
        volume_step=D("0.01"),
        volume_max=D("100"),
        currency_base="XAU",
        currency_profit="USD",
        currency_margin="USD",
        trade_calc_mode=0,
    )


def _eur_spec() -> SymbolSpec:
    return SymbolSpec(
        symbol="EURUSDc",
        digits=5,
        tick_size=D("0.00001"),
        contract_size=D("100000"),
        volume_min=D("0.01"),
        volume_step=D("0.01"),
        volume_max=D("100"),
        currency_base="EUR",
        currency_profit="USD",
        currency_margin="EUR",
        trade_calc_mode=0,
    )


def _btc_spec() -> SymbolSpec:
    return SymbolSpec(
        symbol="BTCUSDc",
        digits=2,
        tick_size=D("0.01"),
        contract_size=D("1"),
        volume_min=D("0.01"),
        volume_step=D("0.01"),
        volume_max=D("100"),
        currency_base="BTC",
        currency_profit="USD",
        currency_margin="USD",
        trade_calc_mode=0,
    )


def _make_ema_pullback_frames(*, side: str) -> tuple[dict[str, pd.DataFrame], pd.Timestamp]:
    sign = 1.0 if side == "buy" else -1.0
    base_px = 2600.0
    zig = (0.0, 5.0, 11.0, 7.0, 3.0, 9.0)
    m_rows = []
    m_t0 = pd.Timestamp("2026-12-01T00:00:00Z")
    for k in range(36):
        leg = (k // 6) * 8.0 + zig[k % 6]
        o = base_px + sign * leg
        c = o + sign * 2.0
        h = max(o, c) + 0.8
        low = min(o, c) - 0.8
        m_rows.append({"datetime": m_t0 + pd.Timedelta(hours=4 * k), "open": o, "high": h, "low": low, "close": c})
    m_df = pd.DataFrame(m_rows)

    s_rows = []
    s_t0 = pd.Timestamp("2026-12-04T00:00:00Z")
    for k in range(60):
        leg = (k // 6) * 4.0 + zig[k % 6] * 0.5
        o = base_px + sign * leg
        c = o + sign * 1.2
        h = max(o, c) + 0.6
        low = min(o, c) - 0.6
        s_rows.append({"datetime": s_t0 + pd.Timedelta(hours=k), "open": o, "high": h, "low": low, "close": c})
    s_df = pd.DataFrame(s_rows)

    t_rows = []
    t_t0 = pd.Timestamp("2026-12-06T00:00:00Z")
    closes_so_far: list[float] = []
    for k in range(70):
        drift = k * 0.65
        o = base_px + sign * (40.0 + drift)
        c = o + sign * 0.70
        h = max(o, c) + 0.45
        low = min(o, c) - 0.45
        if k == 60:
            prev_e21 = float(pd.Series(closes_so_far).ewm(span=21, adjust=False).mean().iloc[-1])
            o = prev_e21 + sign * 0.20
            c = prev_e21 + sign * 1.60
            if side == "buy":
                low = prev_e21 - 0.40
                h = c + 0.25
            else:
                h = prev_e21 + 0.40
                low = c - 0.25
        elif k > 60:
            o = base_px + sign * (40.0 + drift + 18.0)
            c = o + sign * 2.50
            h = max(o, c) + 2.0
            low = min(o, c) - 0.3
        closes_so_far.append(c)
        t_rows.append({"datetime": t_t0 + pd.Timedelta(minutes=15 * k), "open": o, "high": h, "low": low, "close": c})
    t_df = pd.DataFrame(t_rows)
    trig_close = pd.Timestamp("2026-12-06T00:00:00Z") + pd.Timedelta(minutes=15 * 61)
    return {"15min": t_df, "1h": s_df, "4h": m_df}, trig_close


class CrossDomainNewsBlackoutPaperVsLiveParityTests(unittest.TestCase):
    def test_backtest_and_runtime_skip_news_blackout_in_paper_and_block_in_live_for_buy_and_sell(self) -> None:
        for side in ("buy", "sell"):
            with self.subTest(side=side), tempfile.TemporaryDirectory() as tmp:
                frames, trig_close = _make_ema_pullback_frames(side=side)
                start_utc = trig_close - pd.Timedelta(hours=2)
                stream = blp.SymbolPriceStream("XAUUSDc", frames, start_utc, Path(tmp))
                trig_msc = int(trig_close.timestamp() * 1000)
                news_windows = [(trig_msc - 600_000, trig_msc + 600_000, "USD High-Impact NFP")]

                with patch.object(blp, "_passes_market_context_gate", return_value=True):
                    paper_trades = blp.backtest_ema_flow(
                        "XAUUSDc",
                        "X5",
                        "15min",
                        "1h",
                        "4h",
                        frames,
                        stream,
                        news_windows,
                        start_utc,
                        align_setup=False,
                        london_ny_only=False,
                        disp_mult=0.20,
                        max_body_mult=5.0,
                        live_cent_mode=False,
                    )
                    live_trades = blp.backtest_ema_flow(
                        "XAUUSDc",
                        "X5",
                        "15min",
                        "1h",
                        "4h",
                        frames,
                        stream,
                        news_windows,
                        start_utc,
                        align_setup=False,
                        london_ny_only=False,
                        disp_mult=0.20,
                        max_body_mult=5.0,
                        live_cent_mode=True,
                    )

                paper_at_news = [t for t in paper_trades if t.entry_utc == trig_close]
                live_at_news = [t for t in live_trades if t.entry_utc == trig_close]
                self.assertEqual(len(paper_at_news), 1)
                self.assertEqual(paper_at_news[0].side, side)
                self.assertEqual(len(live_at_news), 0)

                base_x5 = next(c for c in DEFAULT_EXPERIMENTAL_FLOWS if c.flow_id == "X5")
                cfg = replace(
                    base_x5,
                    symbol="XAUUSDc",
                    macro_tf="4h",
                    setup_tf="1h",
                    trigger_tf="15min",
                    poi_kind="ema_pullback",
                    live_mode=False,
                    db_path=str(Path(tmp) / "iso_x5.sqlite3"),
                    min_opposing_htf_ob_room_r=None,
                )
                paper_svc = MagicMock()
                paper_svc.market_data = None
                paper_svc.open_position_with_risk.return_value = SimpleNamespace(
                    position_id=f"p-{side}",
                    symbol="XAUUSDc",
                    side=side,
                    volume=D("0.10"),
                    entry_price=D("2640.00"),
                    stop_loss=D("2630.00") if side == "buy" else D("2650.00"),
                    take_profit=D("2658.00") if side == "buy" else D("2622.00"),
                )
                live_exec = MagicMock()
                live_exec.market_data = None

                runner = ExperimentalFlowRunner(
                    cfg,
                    paper_svc,
                    Settings(_env_file=None),
                    live_executor=live_exec,
                )
                runner.service = paper_svc
                runner._journal = lambda *_a, **_kw: None
                runner._notify_boss_entry = lambda *_a, **_kw: None
                runner._latest_market_context = None
                runner._is_in_same_side_sl_cooldown = lambda *_a, **_kw: False
                runner._compute_sl_tp = lambda s, ent, _z, _df: (
                    (ent - D("10"), ent + D("18")) if s == "buy" else (ent + D("10"), ent - D("18"))
                )
                trig_df = frames["15min"].iloc[:61].reset_index(drop=True)
                setup_df = frames["1h"]
                q = Quote("XAUUSDc", trig_msc, D("2640.00"), D("2640.30"), str(trig_msc))
                zone = SMCZone(lower=2638.0, upper=2642.0, side=side, kind="ema_pullback", formed_at=trig_close)

                with patch("app.experimental_flows.liquidity_context.check_news_blackout", return_value="USD NFP") as spy_news:
                    ok_live = runner._execute_entry(
                        side=side,
                        zone=zone,
                        quote=q,
                        trig_df=trig_df,
                        setup_df=setup_df,
                        use_live=True,
                        origin_tag="auto_x5",
                        adjust_tp_barriers=False,
                    )
                    self.assertFalse(ok_live)
                    self.assertEqual(spy_news.call_count, 1)
                    live_exec.open_position_with_risk.assert_not_called()

                    ok_paper = runner._execute_entry(
                        side=side,
                        zone=zone,
                        quote=q,
                        trig_df=trig_df,
                        setup_df=setup_df,
                        use_live=False,
                        origin_tag="auto_x5",
                        adjust_tp_barriers=False,
                    )
                    self.assertTrue(ok_paper)
                    self.assertEqual(spy_news.call_count, 1)
                    paper_svc.open_position_with_risk.assert_called_once()


class AdversarialLifecycleContractAndPaperServiceTests(unittest.TestCase):
    def test_sell_mirror_retry_after_partial_and_ext2_progressive_sl_lock(self) -> None:
        strong_sell = _make_momentum_15m(bullish=False, strong=True)
        ext1_initial = lc.decide_near_tp_action(
            side="sell",
            entry=D("27640.00"),
            current_sl=D("27639.00"),
            current_tp=D("27588.75"),
            current_price=D("27594.00"),
            frame_15m=strong_sell,
            extension_count=0,
            initial_risk=D("38.00"),
            opposing_levels=(),
            partial_done=False,
            defensive_locked=False,
            current_volume=D("0.04"),
            volume_spec_provider=lambda: (D("0.01"), D("0.01")),
        )
        self.assertEqual(ext1_initial.action, lc.ACTION_EXTEND)
        self.assertTrue(ext1_initial.wants_partial)
        self.assertEqual(ext1_initial.partial_volume, D("0.02"))
        self.assertEqual(ext1_initial.remaining_volume, D("0.02"))
        sl_after_partial, tp_after_partial, _ = ext1_initial.extension_levels(True)
        sl_without_partial, _, _ = ext1_initial.extension_levels(False)
        self.assertGreater(sl_after_partial, sl_without_partial)

        ext1_retry = lc.decide_near_tp_action(
            side="sell",
            entry=D("27640.00"),
            current_sl=D("27639.00"),
            current_tp=D("27588.75"),
            current_price=D("27594.00"),
            frame_15m=strong_sell,
            extension_count=0,
            initial_risk=D("38.00"),
            opposing_levels=(),
            partial_done=True,
            defensive_locked=False,
            current_volume=D("0.02"),
            volume_spec_provider=lambda: (D("0.01"), D("0.01")),
        )
        self.assertEqual(ext1_retry.action, lc.ACTION_EXTEND)
        self.assertFalse(ext1_retry.wants_partial)
        self.assertEqual(ext1_retry.new_sl, sl_after_partial)
        self.assertEqual(ext1_retry.new_tp, tp_after_partial)

        ext2 = lc.decide_near_tp_action(
            side="sell",
            entry=D("27640.00"),
            current_sl=sl_after_partial,
            current_tp=tp_after_partial,
            current_price=tp_after_partial + D("4.00"),
            frame_15m=strong_sell,
            extension_count=1,
            initial_risk=D("38.00"),
            opposing_levels=(),
            partial_done=True,
            defensive_locked=False,
            current_volume=D("0.02"),
            volume_spec_provider=lambda: (D("0.01"), D("0.01")),
        )
        self.assertEqual(ext2.action, lc.ACTION_EXTEND)
        self.assertFalse(ext2.wants_partial)
        self.assertLess(ext2.new_sl, sl_after_partial)
        self.assertLess(ext2.new_tp, tp_after_partial)

    def test_paper_service_sell_defensive_lock_then_upgrade_to_partial_and_ext1(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            store = PaperStore(Path(tmp) / "sell_lifecycle.sqlite3")
            store.initialize(D("4000"))
            pos = PaperPosition(
                position_id="sell-pos-1",
                symbol="XAUUSDc",
                side="sell",
                volume=D("0.10"),
                entry_price=D("2650.00"),
                stop_loss=D("2660.00"),
                take_profit=D("2632.00"),
                opened_at_msc=1_000,
                margin_used=D("25"),
            )
            store.open_position(pos, origin="auto_x2")

            spec = _xau_spec()
            svc = PaperTradingService.__new__(PaperTradingService)
            svc.store = store
            svc._lock = threading.RLock()
            svc._quotes = {}
            svc.isolated_paper_label = "x2_xau"
            svc._paper_tp_extensions = {}
            svc._paper_tp_ext_attempts = {}
            svc._paper_partial_done = set()
            svc._paper_defensive_locked = set()
            svc._paper_initial_risks = {}
            svc._lifecycle_hydrated = set()
            svc._resolve_settings = lambda: SimpleNamespace(
                protect_manual_positions=False,
                telegram_bot_token="",
                telegram_chat_id="",
            )
            svc._get_supported_spec = lambda _sym: spec
            svc._currency_to_account = lambda _ccy, _ts, live=False: D("1")
            svc._paper_opposing_htf_levels = lambda _sym, _side, htf_frame=None: []
            svc._update_watchlist = lambda positions=None: None
            svc._notify_position_closed = lambda _t: None

            svc._notify_break_even = lambda *_a, **_kw: None

            svc._get_paper_momentum_frame = lambda _sym, origin="manual", ref_time_msc=None: _make_momentum_15m(
                bullish=False,
                strong=False,
                center=2650.0,
                scale=0.35,
            )
            with patch("app.notifier.notify_defensive_profit_lock") as mock_def, patch("app.notifier.notify_tp_extended"):
                svc.process_tick(Quote("XAUUSDc", 10_000, D("2633.80"), D("2634.00"), "10000"))
                p_after_def = store.get_open_positions()[0]
                self.assertIn("sell-pos-1", svc._paper_defensive_locked)
                self.assertLess(p_after_def.stop_loss, D("2650.00"))
                self.assertEqual(p_after_def.take_profit, D("2632.00"))
                self.assertEqual(p_after_def.volume, D("0.10"))
                mock_def.assert_called_once()

            svc._get_paper_momentum_frame = lambda _sym, origin="manual", ref_time_msc=None: _make_momentum_15m(
                bullish=False,
                strong=True,
                center=2650.0,
                scale=0.35,
            )
            with patch("app.notifier.notify_tp_extended") as mock_ext:
                svc.process_tick(Quote("XAUUSDc", 25_000, D("2633.60"), D("2633.80"), "25000"))
                p_after_ext = store.get_open_positions()[0]
                self.assertIn("sell-pos-1", svc._paper_partial_done)
                self.assertEqual(svc._paper_tp_extensions.get("sell-pos-1"), 1)
                self.assertEqual(p_after_ext.volume, D("0.05"))
                self.assertLess(p_after_ext.take_profit, D("2632.00"))
                mock_ext.assert_called_once()
                self.assertEqual(mock_ext.call_args.kwargs.get("partial_closed_vol"), D("0.05"))
                self.assertEqual(mock_ext.call_args.kwargs.get("remaining_vol"), D("0.05"))


class AdversarialPaperStoreAtomicRollbackTests(unittest.TestCase):
    def test_sell_position_protection_and_partial_close_preserve_balance_and_position_on_any_bad_input(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            store = PaperStore(Path(tmp) / "atomic_sell.sqlite3")
            store.initialize(D("4000.00"))
            store.open_position(
                PaperPosition(
                    position_id="sell-atomic",
                    symbol="XAUUSDc",
                    side="sell",
                    volume=D("0.08"),
                    entry_price=D("2680.00"),
                    stop_loss=D("2692.00"),
                    take_profit=D("2658.00"),
                    opened_at_msc=5_000,
                    margin_used=D("40.00"),
                ),
                origin="auto_x8",
            )
            bal_before = store.get_account().balance

            for bad_sl, bad_tp in (
                (D("-0.01"), D("2658.00")),
                (D("-Infinity"), D("2658.00")),
                (D("2675.00"), D("0")),
                (D("2675.00"), D("-10")),
                (D("2675.00"), D("NaN")),
            ):
                with self.assertRaises(PaperTradingError):
                    store.update_position_protection("sell-atomic", bad_sl, bad_tp)

            for bad_rem, bad_pnl, bad_sl, bad_tp in (
                (D("0"), D("10"), D("2678"), D("2645")),
                (D("-0.02"), D("10"), D("2678"), D("2645")),
                (D("0.08"), D("10"), D("2678"), D("2645")),
                (D("0.09"), D("10"), D("2678"), D("2645")),
                (D("0.04"), D("NaN"), D("2678"), D("2645")),
                (D("0.04"), D("10"), D("-1"), D("2645")),
                (D("0.04"), D("10"), D("2678"), D("0")),
            ):
                with self.assertRaises(PaperTradingError):
                    store.realize_partial_close("sell-atomic", bad_rem, bad_pnl, bad_sl, bad_tp)

            with self.assertRaises(PaperTradingError):
                store.realize_partial_close(
                    "sell-atomic",
                    D("0.04"),
                    D("10"),
                    D("2678"),
                    D("2645"),
                    partial_exit_price=D("0"),
                    partial_closed_at_msc=9_000,
                )

            pos_after = store.get_open_positions()[0]
            self.assertEqual(pos_after.volume, D("0.08"))
            self.assertEqual(pos_after.stop_loss, D("2692.00"))
            self.assertEqual(pos_after.take_profit, D("2658.00"))
            self.assertEqual(store.get_account().balance, bal_before)
            self.assertIsNone(store.get_position_lifecycle("sell-atomic"))


class AdversarialLiveCrossModePortfolioGuardTests(unittest.TestCase):
    @patch("app.live_trading.mt5")
    def test_fx_flow_exempt_from_3r_daily_stop_and_sell_trailed_paper_trade_uses_initial_risk(
        self,
        mock_mt5: MagicMock,
    ) -> None:
        mock_mt5.positions_get.return_value = ()
        with tempfile.TemporaryDirectory() as tmp:
            data_dir = Path(tmp) / "data"
            data_dir.mkdir(parents=True, exist_ok=True)
            live_store = PaperStore(data_dir / "paper_trading.sqlite3")
            live_store.initialize(D("1000"))

            iso_e2 = PaperStore(data_dir / "eur_e2_paper_trading.sqlite3")
            iso_e2.initialize(D("4000"))
            now_msc = int(pd.Timestamp("2026-12-23T14:00:00Z").timestamp() * 1000)

            for idx in range(4):
                pid = f"eur-paper-loss-{idx}"
                pos = PaperPosition(
                    position_id=pid,
                    symbol="EURUSDc",
                    side="sell",
                    volume=D("0.10"),
                    entry_price=D("1.05000"),
                    stop_loss=D("1.05200"),
                    take_profit=D("1.04600"),
                    opened_at_msc=now_msc - 7_200_000 + idx * 300_000,
                    margin_used=D("20"),
                )
                iso_e2.open_position(pos, origin="auto_e2")
                iso_e2.save_position_lifecycle(pid, initial_risk=D("0.00200"))
                iso_e2.close_position(
                    pid,
                    PaperTrade(
                        position=pos,
                        exit_price=D("1.05200"),
                        closed_at_msc=now_msc - 3_600_000 + idx * 300_000,
                        reason="stop_loss",
                        realized_pnl=D("-80"),
                    ),
                )

            md_eur = SimpleNamespace(
                connected=True,
                settings=SimpleNamespace(symbol="EURUSDc"),
                get_symbol_spec=lambda _s: _eur_spec(),
            )
            settings_eur = Settings(_env_file=None, trading_mode="live", live_magic_number=888999, symbol="EURUSDc")
            svc_eur = LiveMT5TradingService(md_eur, settings_eur, live_store)
            svc_eur._enforce_live_portfolio_guard(
                symbol="EURUSDc",
                side="sell",
                origin="auto_e2",
                now_ref_msc=now_msc,
                risk_equity=D("1000"),
            )

            iso_b4 = PaperStore(data_dir / "btc_b4_paper_trading.sqlite3")
            iso_b4.initialize(D("4000"))
            trailed_sell = PaperPosition(
                position_id="b4-trailed-win",
                symbol="BTCUSDc",
                side="sell",
                volume=D("0.02"),
                entry_price=D("90000"),
                stop_loss=D("89200"),
                take_profit=D("87000"),
                opened_at_msc=now_msc - 5_000_000,
                margin_used=D("20"),
            )
            iso_b4.open_position(trailed_sell, origin="auto_b4")
            iso_b4.save_position_lifecycle("b4-trailed-win", initial_risk=D("1000"))
            iso_b4.close_position(
                "b4-trailed-win",
                PaperTrade(
                    position=trailed_sell,
                    exit_price=D("89200"),
                    closed_at_msc=now_msc - 2_000_000,
                    reason="stop_loss",
                    realized_pnl=D("16"),
                ),
            )
            md_btc = SimpleNamespace(
                connected=True,
                settings=SimpleNamespace(symbol="BTCUSDc"),
                get_symbol_spec=lambda _s: _btc_spec(),
            )
            settings_btc = Settings(_env_file=None, trading_mode="live", live_magic_number=888999, symbol="BTCUSDc")
            svc_btc = LiveMT5TradingService(md_btc, settings_btc, live_store)
            r_today, last_sl = svc_btc._read_isolated_paper_guard_stats_readonly(
                symbol="BTCUSDc",
                origin="auto_b4",
                equiv_origins={"auto_b4"},
                day_start_msc=now_msc - 14_400_000,
                btc_cd_since_msc=now_msc - 14_400_000,
                side="sell",
            )
            self.assertAlmostEqual(float(r_today), 0.80, places=4)
            self.assertIsNone(last_sl)


class AdversarialTimeframeAndBossReportingTests(unittest.TestCase):
    def test_boss_flow_weekly_and_minute_causality_and_multi_month_tuning_common(self) -> None:
        self.assertEqual(tuning_common.timeframe_minutes("1M"), 43200)
        self.assertEqual(tuning_common.timeframe_minutes("3M"), 129600)
        self.assertEqual(tuning_common.timeframe_minutes("1w"), 10080)
        self.assertEqual(tuning_common.timeframe_minutes("2w"), 20160)
        self.assertEqual(tuning_common.timeframe_minutes("1m"), 1)
        self.assertEqual(tuning_common.timeframe_minutes("5m"), 5)

        as_of = pd.Timestamp("2026-12-23T10:05:00Z")
        weekly_df = pd.DataFrame(
            [
                {
                    "datetime": pd.Timestamp("2026-12-07T00:00:00Z"),
                    "open": 2600.0,
                    "high": 2660.0,
                    "low": 2580.0,
                    "close": 2640.0,
                },
                {
                    "datetime": pd.Timestamp("2026-12-14T00:00:00Z"),
                    "open": 2640.0,
                    "high": 2690.0,
                    "low": 2610.0,
                    "close": 2670.0,
                },
                {
                    "datetime": pd.Timestamp("2026-12-21T00:00:00Z"),
                    "open": 2670.0,
                    "high": 2950.0,
                    "low": 2500.0,
                    "close": 2900.0,
                },
            ]
        )
        m1_df = pd.DataFrame(
            [
                {
                    "datetime": pd.Timestamp("2026-12-23T10:00:00Z") + pd.Timedelta(minutes=k),
                    "open": 2650.0 + k,
                    "high": 2651.0 + k,
                    "low": 2649.5 + k,
                    "close": 2650.5 + k,
                }
                for k in range(7)
            ]
        )
        past_lp = LiquidityPool(
            kind="pwl",
            price=2610.0,
            side="buy",
            formed_at=pd.Timestamp("2026-12-20T00:00:00Z"),
            score=3.0,
            tier="major",
            priority=1,
            name="Past PWL",
        )
        future_lp = LiquidityPool(
            kind="pwh",
            price=2950.0,
            side="sell",
            formed_at=pd.Timestamp("2026-12-24T00:00:00Z"),
            score=3.5,
            tier="major",
            priority=1,
            name="Future PWH",
        )
        with patch("app.liquidity_context.get_external_liquidity_pools", return_value=[past_lp, future_lp]):
            payload = build_signal_review_payload(
                signal_id="BOSS:w1-m1",
                mode="paper",
                as_of=as_of,
                symbol="XAUUSDc",
                bid=2654.0,
                ask=2654.3,
                htf_tf="1w",
                mtf_tf="15min",
                ltf_tf="1m",
                htf_df=weekly_df,
                mtf_df=_make_momentum_15m(bullish=True, strong=True),
                ltf_df=m1_df,
            )
        self.assertEqual(len(payload["timeframes"]["htf"]["candles"]), 2)
        self.assertEqual(len(payload["timeframes"]["ltf"]["candles"]), 5)
        lp_names = {p["name"] for p in payload["liquidity"]["pools"]}
        self.assertIn("Past PWL", lp_names)
        self.assertNotIn("Future PWH", lp_names)

        settings = Settings(_env_file=None)
        four_bars = pd.DataFrame(
            [{"datetime": pd.Timestamp("2026-06-01T00:00:00Z") + pd.Timedelta(days=30 * i), "close": 1.0} for i in range(4)]
        )
        twenty_bars = pd.DataFrame(
            [{"datetime": pd.Timestamp("2026-12-23T10:00:00Z") + pd.Timedelta(minutes=i), "close": 1.0} for i in range(20)]
        )
        self.assertTrue(analyzer._is_fresh("1M", four_bars, settings, None))
        self.assertFalse(analyzer._is_fresh("1min", four_bars, settings, None))
        self.assertTrue(analyzer._is_fresh("1min", twenty_bars, settings, None))

    def test_trading_report_sell_trailed_sl_r_estimation_and_purge_vacuum_real_execution(self) -> None:
        self.assertEqual(_estimate_r("buy", 2600.0, 2615.0, 2615.0, initial_risk=10.0), 1.5)
        self.assertEqual(_estimate_r("sell", 2600.0, 2585.0, 2585.0, initial_risk=10.0), 1.5)
        self.assertIsNone(_estimate_r("sell", 2600.0, 2585.0, 2585.0, initial_risk=None))
        self.assertEqual(_resolve_live_flow_id("BTCUSDc", "flow_boss"), "BOSS")
        self.assertEqual(resolve_trade_flow_id("flow_boss", "BTCUSDc", "p-1", {}), "BOSS")

        with tempfile.TemporaryDirectory() as tmp:
            data_dir = Path(tmp)
            boss_db = data_dir / "boss_paper.db"
            boss_store = PaperStore(boss_db)
            boss_store.initialize(D("4000"))
            now_msc = int(datetime.now(timezone.utc).timestamp() * 1000)
            pos = PaperPosition(
                position_id="boss-sell-trail",
                symbol="BTCUSDc",
                side="sell",
                volume=D("0.02"),
                entry_price=D("90000"),
                stop_loss=D("89250"),
                take_profit=D("87000"),
                opened_at_msc=now_msc - 900_000,
                margin_used=D("20"),
            )
            boss_store.open_position(pos, origin="flow_BOSS")
            boss_store.save_position_lifecycle("boss-sell-trail", initial_risk=D("500"))
            boss_store.close_position(
                "boss-sell-trail",
                PaperTrade(
                    position=pos,
                    exit_price=D("89250"),
                    closed_at_msc=now_msc - 300_000,
                    reason="stop_loss",
                    realized_pnl=D("15"),
                ),
            )
            rpt = build_symbol_trading_report(
                "BTCUSDc",
                period="all",
                mode_filter="paper",
                origin_filter="auto",
                data_dir=data_dir,
            )
            rec = next(t for t in rpt["recent_trades"] if t["position_id"] == "boss-sell-trail")
            self.assertEqual(rec["flow_id"], "BOSS")
            self.assertEqual(rec["r_est"], 1.5)

            purge_old_data.optimize_sqlite_db(str(boss_db), dry_run=False)
            self.assertTrue(boss_db.exists())


class AdversarialEconCalendarRosterAndParityAuditTests(unittest.TestCase):
    def test_econ_calendar_recovers_from_partial_feed_to_full_feed_and_preserves_manual_pin(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            cal_dir = Path(tmp)
            now_utc = datetime(2026, 12, 23, 12, 0, tzinfo=timezone.utc)
            (cal_dir / "today_events.json").write_text(
                json.dumps(
                    {
                        "macro_summary": "Chế độ Offline: Chưa kết nối được nguồn lịch kinh tế trực tuyến, giữ nguyên trạng thái an toàn.",
                        "news_blackout_windows": [
                            {
                                "title": "Manual Emergency Shield",
                                "currencies": ["USD"],
                                "start_utc": (now_utc + timedelta(hours=1)).isoformat(),
                                "end_utc": (now_utc + timedelta(hours=2)).isoformat(),
                                "source": "manual_pin",
                            },
                            {
                                "title": "Expired Auto CPI",
                                "currencies": ["USD"],
                                "start_utc": (now_utc - timedelta(hours=4)).isoformat(),
                                "end_utc": (now_utc - timedelta(hours=3)).isoformat(),
                                "source": "auto_economic_calendar",
                            },
                            {
                                "title": "Future Auto Retail Sales",
                                "currencies": ["USD"],
                                "start_utc": (now_utc + timedelta(hours=5)).isoformat(),
                                "end_utc": (now_utc + timedelta(hours=6)).isoformat(),
                                "source": "auto_economic_calendar",
                            },
                        ],
                        "thin_liquidity_windows": [],
                    }
                ),
                encoding="utf-8",
            )

            ev_this = [{"title": "Unemployment Claims", "country": "USD", "impact": "High", "date": (now_utc + timedelta(hours=20)).isoformat()}]
            ev_next = [{"title": "ISM Manufacturing PMI", "country": "USD", "impact": "High", "date": (now_utc + timedelta(hours=36)).isoformat()}]

            class _Resp:
                def __init__(self, body: list[dict]) -> None:
                    self.status = 200
                    self._raw = json.dumps(body).encode("utf-8")

                def __enter__(self):
                    return self

                def __exit__(self, *args):
                    return None

                def read(self) -> bytes:
                    return self._raw

            step = {"n": 0}

            def _partial_then_full(req, timeout=10):
                step["n"] += 1
                if step["n"] == 1:
                    return _Resp(ev_this)
                if step["n"] == 2:
                    raise OSError("nextweek transient failure")
                if step["n"] == 3:
                    return _Resp(ev_this)
                return _Resp(ev_next)

            with (
                patch("app.econ_calendar.urllib.request.urlopen", side_effect=_partial_then_full),
                patch("app.econ_calendar.datetime") as mock_dt,
            ):
                mock_dt.now.return_value = now_utc
                mock_dt.fromisoformat.side_effect = datetime.fromisoformat
                res_partial = econ_calendar.fetch_and_update_events(cal_dir, cache_ttl_minutes=60)
                titles_partial = [w["title"] for w in res_partial["news_blackout_windows"]]
                self.assertIn("Manual Emergency Shield", titles_partial)
                self.assertIn("Future Auto Retail Sales", titles_partial)
                self.assertNotIn("Expired Auto CPI", titles_partial)
                self.assertFalse((cal_dir / "econ_calendar_cache.json").exists())

                res_full = econ_calendar.fetch_and_update_events(cal_dir, cache_ttl_minutes=60)
                titles_full = [w["title"] for w in res_full["news_blackout_windows"]]
                self.assertIn("Manual Emergency Shield", titles_full)
                self.assertTrue(any("Unemployment Claims" in t for t in titles_full))
                self.assertTrue(any("ISM Manufacturing PMI" in t for t in titles_full))
                self.assertTrue((cal_dir / "econ_calendar_cache.json").exists())
                self.assertNotIn("Chế độ Offline:", res_full["macro_summary"])

    def test_roster_ssot_preload_snapshot_matches_direct_helpers_across_multiple_flows(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "data").mkdir(parents=True, exist_ok=True)
            (root / "configs").mkdir(parents=True, exist_ok=True)
            main_db = root / "data" / "paper_trading.sqlite3"
            store = PaperStore(main_db)
            store.initialize(D("4000"))

            now_utc = datetime.now(timezone.utc)
            now_msc = int(now_utc.timestamp() * 1000)
            today_start_msc = int(now_utc.replace(hour=0, minute=0, second=0, microsecond=0).timestamp() * 1000)

            p1 = PaperPosition(
                position_id="x1-open",
                symbol="XAUUSDc",
                side="sell",
                volume=D("0.05"),
                entry_price=D("2660"),
                stop_loss=D("2670"),
                take_profit=D("2640"),
                opened_at_msc=now_msc - 300_000,
                margin_used=D("0"),
            )
            store.open_position(p1, origin="auto_smc")

            p2 = PaperPosition(
                position_id="g1-closed",
                symbol="GBPUSDc",
                side="buy",
                volume=D("0.10"),
                entry_price=D("1.26000"),
                stop_loss=D("1.25800"),
                take_profit=D("1.26400"),
                opened_at_msc=today_start_msc + 60_000,
                margin_used=D("0"),
            )
            store.open_position(p2, origin="auto_g1")
            store.close_position(
                "g1-closed",
                PaperTrade(
                    position=p2,
                    exit_price=D("1.26400"),
                    closed_at_msc=today_start_msc + 120_000,
                    reason="take_profit",
                    realized_pnl=D("80"),
                ),
            )

            snap = roster_ssot._preload_shared_db_snapshot_readonly(
                main_db,
                root,
                eff_cutoff_msc=today_start_msc,
            )
            self.assertIsNotNone(snap)

            for fid, sym, origins in (
                ("X1", "XAUUSDc", {"auto_x1", "auto_smc"}),
                ("G1", "GBPUSDc", {"auto_g1", "auto_smc"}),
                ("B1", "BTCUSDc", {"auto_b1", "auto_smc"}),
            ):
                open_snap = roster_ssot._read_open_positions_from_db(
                    main_db,
                    root,
                    is_shared_db=True,
                    flow_id=fid,
                    flow_symbol=sym,
                    matching_origins=origins,
                    shared_snapshot=snap,
                )
                open_direct = roster_ssot._read_open_positions_from_db(
                    main_db,
                    root,
                    is_shared_db=True,
                    flow_id=fid,
                    flow_symbol=sym,
                    matching_origins=origins,
                    shared_snapshot=None,
                )
                self.assertEqual(open_snap, open_direct)

                stats_snap = roster_ssot._compute_today_stats_for_flow(
                    db_path=main_db,
                    is_shared_db=True,
                    flow_symbol=sym,
                    matching_origins=origins,
                    fallback_balance=4000.0,
                    day_start_msc=today_start_msc,
                    shared_snapshot=snap,
                )
                stats_direct = roster_ssot._compute_today_stats_for_flow(
                    db_path=main_db,
                    is_shared_db=True,
                    flow_symbol=sym,
                    matching_origins=origins,
                    fallback_balance=4000.0,
                    day_start_msc=today_start_msc,
                    shared_snapshot=None,
                )
                self.assertEqual(stats_snap, stats_direct)

    def test_parity_audit_per_flow_coverage_handles_zero_db_trade_flow_and_recent_seeded_flow(self) -> None:
        t_dec01 = int(pd.Timestamp("2026-12-01T08:00:00Z").timestamp() * 1000)
        t_dec21 = int(pd.Timestamp("2026-12-21T08:00:00Z").timestamp() * 1000)
        db_trades = [
            {
                "db_file": "data/paper_trading.sqlite3",
                "mode": "LIVE",
                "position_id": "b1-dec01",
                "flow_id": "B1",
                "symbol": "BTCUSDc",
                "side": "buy",
                "volume": 0.01,
                "entry_price": 90000.0,
                "stop_loss": 89000.0,
                "take_profit": 91800.0,
                "exit_price": 91800.0,
                "opened_at_msc": t_dec01,
                "closed_at_msc": t_dec01 + 3_600_000,
                "is_open": False,
                "outcome": "TP",
                "r_mult": 1.8,
                "lifecycle": None,
            },
            {
                "db_file": "data/xau_x10_paper_trading.sqlite3",
                "mode": "PAPER",
                "position_id": "x10-dec21",
                "flow_id": "X10",
                "symbol": "XAUUSDc",
                "side": "sell",
                "volume": 0.10,
                "entry_price": 2650.0,
                "stop_loss": 2660.0,
                "take_profit": 2632.0,
                "exit_price": 2632.0,
                "opened_at_msc": t_dec21,
                "closed_at_msc": t_dec21 + 1_800_000,
                "is_open": False,
                "outcome": "TP",
                "r_mult": 1.8,
                "lifecycle": None,
            },
        ]
        bt_trades = [
            {
                "flow_id": "X10",
                "symbol": "XAUUSDc",
                "side": "buy",
                "entry_utc": "2026-12-03T10:00:00Z",
                "exit_utc": "2026-12-03T11:00:00Z",
                "entry": 2610.0,
                "sl": 2600.0,
                "tp": 2628.0,
                "outcome": "TP",
                "r_mult": 1.8,
                "lifecycle_note": "",
            },
            {
                "flow_id": "G2",
                "symbol": "GBPUSDc",
                "side": "sell",
                "entry_utc": "2026-12-18T10:00:00Z",
                "exit_utc": "2026-12-18T11:00:00Z",
                "entry": 1.2650,
                "sl": 1.2670,
                "tp": 1.2614,
                "outcome": "TP",
                "r_mult": 1.8,
                "lifecycle_note": "",
            },
        ]
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            data_dir = root / "data"
            data_dir.mkdir(parents=True, exist_ok=True)
            report = pda.classify_parity_drift(
                {
                    "start_utc": "2026-12-01T00:00:00Z",
                    "end_utc": "2026-12-22T00:00:00Z",
                    "trades": bt_trades,
                },
                {
                    "window_trades": db_trades,
                    "all_flow_trades": db_trades,
                    "carry_over_trades": [],
                    "flows_meta": {
                        "B1": {"timeframes": {"trigger_tf": "15min"}},
                        "X10": {"timeframes": {"trigger_tf": "3min"}},
                        "G2": {"timeframes": {"trigger_tf": "15min"}},
                    },
                },
                root_dir=root,
                data_dir=data_dir,
            )
        by_flow = {it["flow_id"]: it for it in report["items"] if it.get("bt_trade")}
        self.assertEqual(by_flow["X10"]["category"], "BT_ONLY_DATA_OR_GATE")
        self.assertIn("DB_WINDOW_OUT_OF_SCOPE", by_flow["X10"]["sub_category"])
        self.assertEqual(by_flow["G2"]["category"], "LOGIC_PARITY_ALERT")
        self.assertEqual(by_flow["G2"]["sub_category"], "BT_ONLY_UNEXPLAINED")


if __name__ == "__main__":
    unittest.main()

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from decimal import Decimal
from enum import Enum
import inspect
import json
import math
from pathlib import Path
import sqlite3
import tempfile
import unittest
from unittest.mock import patch

import numpy as np
import pandas as pd

from app import (
    config_ledger,
    econ_calendar,
    flow_storage_identity,
    indicators,
    lifecycle_contract,
    liquidity_context,
    map_plan_archive,
    paper_api,
    paper_store,
    paper_trading,
    routine_state,
    sl_drift,
    smc_risk,
)
from app.configs import THIN_LIQUIDITY_RISK_MULT, TRADE_RISK_FRACTION
from app.liquidity import LiquidityPool
from app.paper_trading import Quote, SymbolSpec
from app.vector_core.event_jump import _compute_single_path_excursion
from app.vector_core.market_tensor import slice_price_stream_after_with_mask
from app.vector_core.trade_ledger import (
    CanonicalTradeLedger,
    DailyCumulativeRLedger,
    compute_vector_sl_drift_from_arrays,
)
from scripts import backtest_live_parity as blp
from tools import agent_hooks, parity_drift_audit
from tools.radartrading_ops import file_io, roster_ssot


class _FakeSideEnum(Enum):
    BUY = "buy"
    SELL = "sell"


class _FakeMarketData:
    def __init__(self, quotes: dict[str, Quote], specs: dict[str, SymbolSpec] | None = None) -> None:
        self.connected = True
        self._quotes = quotes
        self._specs = specs or {}

    def get_symbols(self) -> list[SymbolSpec]:
        return list(self._specs.values())

    def get_quote(self, symbol: str) -> Quote | None:
        return self._quotes.get(symbol)

    def get_latest_quote(self, symbol: str) -> Quote | None:
        return self._quotes.get(symbol)

    def get_quote_age_seconds(self, symbol: str) -> float:
        return 0.1


class TestWave5CrossDomainCalendarArchiveParity(unittest.TestCase):
    def test_multibank_red_holiday_exclude_currencies_live_vs_pit_archive_parity(self) -> None:
        now_utc = datetime(2026, 12, 24, 12, 0, tzinfo=timezone.utc)
        raw_events = [
            {"title": "Christmas Day", "country": "USD", "impact": "Holiday", "date": "2026-12-25T00:00:00Z"},
            {"title": "Christmas Day", "country": "EUR", "impact": "Holiday", "date": "2026-12-25T00:00:00Z"},
            {"title": "Christmas Day", "country": "GBP", "impact": "Holiday", "date": "2026-12-25T00:00:00Z"},
        ]
        cal = econ_calendar.transform_raw_calendar_events(raw_events, now_utc=now_utc)
        self.assertEqual(len(cal["news_blackout_windows"]), 1)
        self.assertEqual(len(cal["thin_liquidity_windows"]), 0)
        red_win = cal["news_blackout_windows"][0]
        self.assertEqual(red_win.get("holiday_tier"), "red")
        self.assertIn("BTC", red_win.get("exclude_currencies", []))

        with tempfile.TemporaryDirectory() as td:
            td_path = Path(td)
            map_path = td_path / "daily_liquidity_map.json"
            arch_dir = td_path / "archive"
            map_payload = {
                "generated_at_utc": "2026-12-24T12:00:00+00:00",
                "symbols": {},
                "news_blackout_windows": cal["news_blackout_windows"],
                "thin_liquidity_windows": cal["thin_liquidity_windows"],
            }
            map_path.write_text(json.dumps(map_payload), encoding="utf-8")
            map_plan_archive.append_map_plan_snapshot(
                map_payload,
                archive_dir=arch_dir,
                source="test",
                snapshot_at_utc=now_utc,
            )

            check_ts = datetime(2026, 12, 25, 10, 0, tzinfo=timezone.utc)
            check_pd = pd.Timestamp(check_ts)

            for sym in ("XAUUSDc", "EURUSDc", "GBPUSDc"):
                self.assertIsNotNone(liquidity_context.check_news_blackout(sym, check_ts, map_path=map_path))
                pit_wins = map_plan_archive.load_archived_news_windows_pit_msc(sym, archive_dir=arch_dir)
                non_pit_wins = map_plan_archive.load_archived_news_windows_msc(sym, archive_dir=arch_dir)
                self.assertEqual(len(pit_wins), 1, msg=f"expected PIT window for {sym}")
                self.assertEqual(len(non_pit_wins), 1, msg=f"expected non-PIT window for {sym}")
                self.assertTrue(blp._check_pit_news_blackout(sym, check_pd, pit_wins))

            self.assertIsNone(liquidity_context.check_news_blackout("BTCUSDc", check_ts, map_path=map_path))
            btc_pit = map_plan_archive.load_archived_news_windows_pit_msc("BTCUSDc", archive_dir=arch_dir)
            btc_non_pit = map_plan_archive.load_archived_news_windows_msc("BTCUSDc", archive_dir=arch_dir)
            self.assertEqual(btc_pit, [])
            self.assertEqual(btc_non_pit, [])
            self.assertFalse(blp._check_pit_news_blackout("BTCUSDc", check_pd, btc_pit))

    def test_thin_liquidity_exclude_currencies_and_risk_scale_live_vs_backtest_parity(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            td_path = Path(td)
            map_path = td_path / "daily_liquidity_map.json"
            arch_dir = td_path / "archive"
            map_payload = {
                "generated_at_utc": "2026-11-25T12:00:00+00:00",
                "symbols": {},
                "news_blackout_windows": [],
                "thin_liquidity_windows": [
                    {
                        "title": "USD Thanksgiving Thin Liquidity",
                        "currencies": ["USD", "XAU"],
                        "exclude_currencies": ["BTC", "ETH"],
                        "start_utc": "2026-11-26T00:00:00+00:00",
                        "end_utc": "2026-11-26T23:59:59+00:00",
                        "min_pool_score": 3.5,
                        "source": "auto_economic_calendar",
                        "holiday_tier": "yellow",
                    }
                ],
            }
            map_path.write_text(json.dumps(map_payload), encoding="utf-8")
            map_plan_archive.append_map_plan_snapshot(
                map_payload,
                archive_dir=arch_dir,
                source="test",
                snapshot_at_utc=datetime(2026, 11, 25, 12, 0, tzinfo=timezone.utc),
            )

            at_dt = datetime(2026, 11, 26, 14, 0, tzinfo=timezone.utc)
            at_pd = pd.Timestamp(at_dt)

            xau_frac, xau_note = smc_risk.resolve_effective_trade_risk_fraction("XAUUSDc", at_dt, map_path=map_path)
            self.assertIsNotNone(xau_note)
            self.assertEqual(xau_frac, TRADE_RISK_FRACTION * THIN_LIQUIDITY_RISK_MULT)

            btc_frac, btc_note = smc_risk.resolve_effective_trade_risk_fraction("BTCUSDc", at_dt, map_path=map_path)
            self.assertIsNone(btc_note)
            self.assertEqual(btc_frac, TRADE_RISK_FRACTION)

            xau_thin_pit = map_plan_archive.load_archived_thin_windows_pit_msc("XAUUSDc", archive_dir=arch_dir)
            btc_thin_pit = map_plan_archive.load_archived_thin_windows_pit_msc("BTCUSDc", archive_dir=arch_dir)
            self.assertEqual(len(xau_thin_pit), 1)
            self.assertEqual(btc_thin_pit, [])

            blp._THIN_ARCHIVE_CACHE.clear()
            with patch.object(blp, "_resolve_bt_archive_dir", return_value=arch_dir), patch.object(
                blp, "_live_map_generated_at_utc", return_value=pd.Timestamp("2026-12-01T00:00:00Z")
            ):
                self.assertTrue(blp._check_pit_thin_liquidity_active("XAUUSDc", at_pd))
                self.assertFalse(blp._check_pit_thin_liquidity_active("BTCUSDc", at_pd))

                vol_normal = blp._estimate_position_volume(
                    "XAUUSDc", "buy", 2650.0, 2640.0, live_cent_mode=False, equity_raw=10000.0, at_utc=None
                )
                vol_thin = blp._estimate_position_volume(
                    "XAUUSDc", "buy", 2650.0, 2640.0, live_cent_mode=False, equity_raw=10000.0, at_utc=at_pd
                )
                self.assertGreater(vol_normal, vol_thin)
                self.assertLessEqual(vol_thin, vol_normal * THIN_LIQUIDITY_RISK_MULT + Decimal("0.01"))


class TestWave5Domain1ShieldsRiskAndParity(unittest.TestCase):
    def test_resolve_effective_trade_risk_fraction_fail_closed_invalid_base(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            map_path = Path(td) / "map.json"
            map_path.write_text(json.dumps({"thin_liquidity_windows": []}), encoding="utf-8")
            for bad in (True, False, Decimal("NaN"), Decimal("Infinity"), Decimal("-0.01"), Decimal("0"), "bad"):
                frac, note = smc_risk.resolve_effective_trade_risk_fraction(
                    "XAUUSDc",
                    datetime(2026, 6, 1, 10, 0, tzinfo=timezone.utc),
                    base_risk_fraction=bad,
                    map_path=map_path,
                )
                self.assertEqual(frac, TRADE_RISK_FRACTION)
                self.assertIsNone(note)

    def test_to_utc_msc_rejects_bool_nan_inf_nat_and_matches_naive_utc(self) -> None:
        for bad in (None, True, False, float("nan"), float("inf"), float("-inf"), pd.NaT, "not-a-date"):
            self.assertIsNone(blp._to_utc_msc(bad))
        naive = datetime(2026, 5, 10, 8, 30, 0)
        aware = datetime(2026, 5, 10, 8, 30, 0, tzinfo=timezone.utc)
        self.assertEqual(blp._to_utc_msc(naive), blp._to_utc_msc(aware))
        self.assertEqual(blp._to_utc_msc(pd.Timestamp("2026-05-10 08:30:00")), blp._to_utc_msc(aware))

    def test_spread_gate_checked_before_seen_zones_and_used_windows_in_backtest(self) -> None:
        for fn, markers in (
            (blp.backtest_ict_2022_flow, ("seen_zones.add(z_key)",)),
            (blp.backtest_silver_bullet_flow, ("seen_zones.add(z_key)", "used_windows.add((day_id, kz))")),
            (blp.backtest_experimental_poi_flow, ("seen_ote_zones.add(",)),
        ):
            src = inspect.getsource(fn)
            sp_idx = src.find("stream.is_entry_spread_blocked(")
            self.assertGreater(sp_idx, -1, msg=f"missing spread gate in {fn.__name__}")
            for marker in markers:
                m_idx = src.find(marker)
                self.assertGreater(m_idx, sp_idx, msg=f"{marker} must happen AFTER spread gate in {fn.__name__}")

    def test_lifecycle_contract_and_sl_drift_parity_with_vector_ledger(self) -> None:
        self.assertTrue(lifecycle_contract.is_sl_not_widened(_FakeSideEnum.BUY, Decimal("100"), Decimal("101")))
        self.assertFalse(lifecycle_contract.is_sl_not_widened(_FakeSideEnum.BUY, Decimal("100"), Decimal("99")))
        self.assertTrue(lifecycle_contract.is_sl_not_widened(_FakeSideEnum.SELL, Decimal("100"), Decimal("99")))
        self.assertFalse(lifecycle_contract.is_sl_not_widened(_FakeSideEnum.SELL, Decimal("100"), Decimal("101")))
        self.assertFalse(lifecycle_contract.is_sl_not_widened("buy", True, Decimal("101")))
        self.assertFalse(lifecycle_contract.is_sl_not_widened("sell", Decimal("100"), float("nan")))

        base = datetime(2026, 8, 1, 12, 0, tzinfo=timezone.utc)
        records = []
        ts_arr = []
        sl_arr = []
        for i in range(10):
            dt = base + timedelta(days=i)
            is_sl = 1 if i % 2 == 0 else 0
            records.append({"closed_at": dt.isoformat(), "outcome": "SL" if is_sl else "TP"})
            ts_arr.append(int(dt.timestamp() * 1000))
            sl_arr.append(float(is_sl))
        records.append({"closed_at": True, "outcome": "SL"})
        ts_arr.append(-100)
        sl_arr.append(float("nan"))

        res_py = sl_drift.compute_rolling_sl_drift(records, min_trades=4, min_active_days=2)
        res_vec = compute_vector_sl_drift_from_arrays(
            np.asarray(ts_arr, dtype=np.int64),
            np.asarray(sl_arr, dtype=np.float64),
            min_trades=4,
            min_active_days=2,
        )
        self.assertEqual(res_py["n"], res_vec["n"])
        self.assertAlmostEqual(res_py["overall_sl_pct"], res_vec["overall_sl_pct"], places=6)
        self.assertEqual(res_py["drift_status"], res_vec["drift_status"])


class TestWave5Domain2VectorCoreAndLiquidity(unittest.TestCase):
    def test_stitched_tick_and_subbar_mask_buy_sell_symmetry_in_sim_forward(self) -> None:
        t0 = 1_760_000_000_000
        tick_msc = np.array([t0 + 1_000, t0 + 2_000], dtype=np.int64)
        tick_bid = np.array([2650.0, 2649.5], dtype=np.float64)
        tick_ask = np.array([2650.2, 2649.7], dtype=np.float64)
        sub_msc = np.array([t0 + 300_000, t0 + 600_000], dtype=np.int64)
        sub_bid = np.array([2635.0, 2670.0], dtype=np.float64)
        sub_ask = np.array([2635.2, 2670.2], dtype=np.float64)

        m, b, a, mask = slice_price_stream_after_with_mask(
            tick_msc, tick_bid, tick_ask, sub_msc, sub_bid, sub_ask, t0
        )
        self.assertEqual(len(m), 4)
        self.assertEqual(mask.tolist(), [True, True, False, False])

        class _StubStream:
            def slice_after_with_mask(self, start_msc: int, max_days: int = 7):
                return m, b, a, mask

        sim_buy_sub = blp._sim_forward_live_parity(
            "XAUUSDc", _StubStream(), t0, "buy", 2650.0, 2640.0, 2670.0, 10.0, Decimal("0.10"),
            momentum_df=pd.DataFrame(), momentum_close_msc=np.empty(0, dtype=np.int64),
            opposing_walls=[], news_windows_msc=[],
        )
        self.assertEqual(sim_buy_sub["outcome"], "SL")
        self.assertAlmostEqual(sim_buy_sub["exit_px"], 2640.0, places=4)
        self.assertFalse(sim_buy_sub["tick_exact"])

        sub_bid_sell = np.array([2670.0, 2675.0], dtype=np.float64)
        sub_ask_sell = np.array([2670.2, 2675.2], dtype=np.float64)
        ms, bs, as_, masks = slice_price_stream_after_with_mask(
            tick_msc, tick_bid, tick_ask, sub_msc, sub_bid_sell, sub_ask_sell, t0
        )

        class _StubSellStream:
            def slice_after_with_mask(self, start_msc: int, max_days: int = 7):
                return ms, bs, as_, masks

        sim_sell_sub = blp._sim_forward_live_parity(
            "XAUUSDc", _StubSellStream(), t0, "sell", 2650.0, 2660.0, 2620.0, 10.0, Decimal("0.10"),
            momentum_df=pd.DataFrame(), momentum_close_msc=np.empty(0, dtype=np.int64),
            opposing_walls=[], news_windows_msc=[],
        )
        self.assertEqual(sim_sell_sub["outcome"], "SL")
        self.assertAlmostEqual(sim_sell_sub["exit_px"], 2660.0, places=4)
        self.assertFalse(sim_sell_sub["tick_exact"])

    def test_canonical_ledger_daily_r_and_excursion_with_non_finite_inputs(self) -> None:
        df = pd.DataFrame(
            [
                {
                    "entry_utc": "2026-09-01T10:00:00Z",
                    "exit_utc": "2026-09-01T11:00:00Z",
                    "side": "buy",
                    "entry": 2650.0,
                    "sl": 2640.0,
                    "tp": float("inf"),
                    "risk": float("nan"),
                    "r_mult": float("nan"),
                    "outcome": "SL",
                    "flow_id": "X1",
                    "symbol": "XAUUSDc",
                },
                {
                    "entry_utc": "not-a-ts",
                    "exit_utc": "not-a-ts",
                    "side": "sell",
                    "entry": float("nan"),
                    "sl": 2660.0,
                    "tp": 2630.0,
                    "risk": 10.0,
                    "r_mult": 1.5,
                    "outcome": "TP",
                    "flow_id": "X1",
                    "symbol": "XAUUSDc",
                },
            ]
        )
        ledger = CanonicalTradeLedger.from_dataframe(df)
        self.assertEqual(ledger.entry.size, 2)
        self.assertTrue(np.all(np.isfinite(ledger.entry)))
        self.assertTrue(np.all(np.isfinite(ledger.r_mult)))

        exc = _compute_single_path_excursion(
            is_buy=True,
            entry=float("nan"),
            sl=float("inf"),
            tp=float("nan"),
            risk=float("nan"),
            r_mult=float("nan"),
            outcome="SL",
            en_msc=int(np.iinfo(np.int64).min),
            ex_msc=int(np.iinfo(np.int64).min),
            lifecycle_note="BE1.2R",
            stream=None,
        )
        self.assertTrue(math.isfinite(float(exc["mfe_r"])))
        self.assertTrue(math.isfinite(float(exc["mae_r"])))

        day0 = 1_760_000_000_000
        daily = DailyCumulativeRLedger.from_events(
            np.array([day0 + 1000, day0 + 2000, day0 + 3000], dtype=np.int64),
            np.array([1.0, float("nan"), -0.5], dtype=np.float64),
        )
        self.assertAlmostEqual(daily.realized_r_at(day0 + 5000), 0.5, places=6)

    def test_liquidity_context_and_indicators_nan_inf_fail_closed(self) -> None:
        trig_df = pd.DataFrame(
            {
                "datetime": pd.date_range("2026-09-01", periods=3, freq="5min", tz="UTC"),
                "open": [2650.0, 2651.0, 2652.0],
                "high": [2652.0, 2653.0, float("inf")],
                "low": [2648.0, 2649.0, 2650.0],
                "close": [2651.0, 2652.0, 2651.0],
            }
        )
        pools = [
            LiquidityPool(
                side="sell",
                price=2680.0,
                lower=2679.5,
                upper=2680.5,
                bias="bearish",
                label="PDH",
                distance_abs=29.0,
                kind="PDH",
                score=4.0,
            )
        ]
        dol = liquidity_context.select_tiered_clear_path_dol_target(
            symbol="XAUUSDc",
            poi_kind="ob",
            side="buy",
            entry=2651.0,
            risk=10.0,
            primary_rr=2.0,
            trig_df=trig_df,
            setup_df=None,
            external_pools=pools,
            cur_atr=5.0,
        )
        self.assertIsNone(dol.target)
        self.assertEqual(dol.rejected_gate, "invalid_last_bar")

        adj = liquidity_context.adjust_tp_for_htf_barriers(
            "XAUUSDc", "buy", Decimal("NaN"), Decimal("2680"), 5.0, external_pools=pools
        )
        self.assertEqual(adj, Decimal("2680"))

        wall_block = liquidity_context.check_htf_wall_room_gate(
            "XAUUSDc", "buy", Decimal("2650"), Decimal("NaN"), external_pools=pools
        )
        self.assertIsNone(wall_block)

        sh_ok, sh_sl, sh_msg = liquidity_context.check_pre_news_shield(
            "XAUUSDc", "buy", Decimal("2650"), Decimal("2640"), Decimal("NaN"), Decimal("10"), Decimal("0.5")
        )
        self.assertFalse(sh_ok)
        self.assertIsNone(sh_sl)
        self.assertIsNone(sh_msg)

        ticks_no_ts = pd.DataFrame({"bid": [2650.0], "ask": [2650.5]})
        self.assertTrue(indicators.resample_ticks(ticks_no_ts, "1min").empty)


class TestWave5Domain3And4SpecialPathAndExecutionSeams(unittest.TestCase):
    def test_windows_special_char_sqlite_path_across_all_readonly_readers(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            special_dir = Path(td) / "data#v1 %20 test"
            special_dir.mkdir(parents=True, exist_ok=True)
            db_path = special_dir / "paper_trading.sqlite3"

            store = paper_store.PaperStore(db_path)
            store.initialize(initial_balance=Decimal("10000"))
            now_msc = int(datetime.now(timezone.utc).timestamp() * 1000)
            conn = sqlite3.connect(db_path)
            try:
                conn.execute(
                    """
                    INSERT INTO closed_trades (
                        position_id, symbol, side, volume, entry_price, exit_price,
                        stop_loss, take_profit, realized_pnl, margin_used, reason,
                        opened_at_msc, closed_at_msc
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        "ok-1", "XAUUSDc", "buy", "0.10", "2650.00", "2660.00",
                        "2640.00", "2660.00", "10.00", "100.00", "take_profit",
                        now_msc - 60000, now_msc,
                    ),
                )
                conn.execute(
                    """
                    INSERT INTO closed_trades (
                        position_id, symbol, side, volume, entry_price, exit_price,
                        stop_loss, take_profit, realized_pnl, margin_used, reason,
                        opened_at_msc, closed_at_msc
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        "bad-nan", "XAUUSDc", "buy", "0.10", "NaN", "2660.00",
                        "2640.00", "2660.00", "10.00", "100.00", "take_profit",
                        now_msc - 60000, now_msc,
                    ),
                )
                conn.commit()
            finally:
                conn.close()

            uri = file_io.sqlite_readonly_uri(db_path)
            self.assertIn("%23", uri)
            self.assertIn("%2520", uri)
            self.assertIn("%20", uri)

            for fn in (
                routine_state._connect_readonly,
                roster_ssot._connect_readonly,
                parity_drift_audit._connect_readonly,
            ):
                conn_ro = fn(db_path)
                self.assertIsNotNone(conn_ro, msg=f"{fn.__module__}._connect_readonly failed on special path")
                try:
                    cnt = conn_ro.execute("SELECT COUNT(*) FROM closed_trades").fetchone()[0]
                    self.assertEqual(cnt, 2)
                finally:
                    conn_ro.close()

            loaded = routine_state.load_closed_trades_readonly(db_path, cutoff_msc=now_msc - 86_400_000)
            self.assertEqual(len(loaded), 1)
            self.assertEqual(loaded[0]["position_id"], "ok-1")

            data_root = Path(td) / "ws#1 %20 test"
            (data_root / "data").mkdir(parents=True, exist_ok=True)
            open_db = data_root / "data" / "paper_trading.sqlite3"
            s2 = paper_store.PaperStore(open_db)
            s2.initialize(initial_balance=Decimal("10000"))
            self.assertEqual(agent_hooks.count_open_positions_in_data_dir(data_root), 0)

    def test_paper_service_open_position_with_thin_liquidity_risk_fraction_and_fallback(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            db_path = Path(td) / "paper.sqlite3"
            store = paper_store.PaperStore(db_path)
            store.initialize(initial_balance=Decimal("10000"))
            spec = SymbolSpec(
                symbol="XAUUSDc",
                digits=2,
                tick_size=Decimal("0.01"),
                contract_size=Decimal("1"),
                volume_min=Decimal("0.01"),
                volume_max=Decimal("100"),
                volume_step=Decimal("0.01"),
                currency_base="XAU",
                currency_profit="USD",
                currency_margin="USD",
                trade_calc_mode=0,
            )
            now_msc = int(datetime.now(timezone.utc).timestamp() * 1000)
            quote = Quote(
                symbol="XAUUSDc",
                time_msc=now_msc,
                bid=Decimal("2650.00"),
                ask=Decimal("2650.20"),
                cursor="c1",
            )
            svc = paper_api.PaperTradingService(
                store=store,
                market_data=_FakeMarketData({"XAUUSDc": quote}, {"XAUUSDc": spec}),
            )
            svc._specs["XAUUSDc"] = spec
            svc._specs["xauusdc"] = spec
            svc._quotes["XAUUSDc"] = quote
            svc._quotes["xauusdc"] = quote
            with patch.object(svc, "is_symbol_active", return_value=True), patch.object(
                svc, "_get_supported_spec", return_value=spec
            ), patch.object(svc, "_fresh_quote", return_value=quote), patch.object(
                svc, "_require_ready_to_trade", return_value=None
            ), patch.object(svc, "_update_watchlist", return_value=None), patch(
                "app.notifier.send_telegram", return_value=False
            ):
                pos_full = svc.open_position_with_risk(
                    "XAUUSDc", "buy", Decimal("2640.00"), Decimal("2670.00"), origin="manual"
                )
                pos_thin = svc.open_position_with_risk(
                    "XAUUSDc",
                    "buy",
                    Decimal("2640.00"),
                    Decimal("2670.00"),
                    origin="manual",
                    risk_fraction=TRADE_RISK_FRACTION * THIN_LIQUIDITY_RISK_MULT,
                )
                pos_nan = svc.open_position_with_risk(
                    "XAUUSDc",
                    "buy",
                    Decimal("2640.00"),
                    Decimal("2670.00"),
                    origin="manual",
                    risk_fraction=Decimal("NaN"),
                )
            self.assertAlmostEqual(
                float(pos_thin.volume),
                float(pos_full.volume) * float(THIN_LIQUIDITY_RISK_MULT),
                delta=0.05,
            )
            self.assertAlmostEqual(float(pos_nan.volume), float(pos_full.volume), delta=0.05)

            with self.assertRaises(paper_trading.PaperTradingError):
                paper_api._snap_price(Decimal("NaN"), spec)

    def test_config_ledger_and_flow_storage_identity_collision_edge_cases(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            ledger_path = Path(td) / "config_ledger.jsonl"
            cfg_old = {"symbol": "XAUUSDc", "rr": 1.2, "bad": float("nan"), "inf_v": float("inf")}
            cfg_new = {"symbol": "XAUUSDc", "rr": 1.5, "bad": float("nan"), "inf_v": float("inf")}
            first = config_ledger.append_config_ledger_entry(
                flow_id="X1",
                symbol="XAUUSDc",
                old_cfg=cfg_old,
                new_cfg=cfg_new,
                actor="qa",
                ledger_path=ledger_path,
            )
            self.assertIsNotNone(first)
            second = config_ledger.append_config_ledger_entry(
                flow_id="X1",
                symbol="XAUUSDc",
                old_cfg=cfg_new,
                new_cfg=cfg_new,
                actor="qa",
                ledger_path=ledger_path,
            )
            self.assertIsNone(second)

            p1 = Path(td) / "data" / "flow_x1.sqlite3"
            p2 = Path(td) / "data" / "sub" / ".." / "FLOW_X1.sqlite3"
            id1 = flow_storage_identity.FlowStorageIdentity(
                flow_id="X1", symbol="XAUUSDc", mode="paper", db_path=p1
            )
            id2 = flow_storage_identity.FlowStorageIdentity(
                flow_id="X2", symbol="XAUUSDc", mode="paper", db_path=p2
            )
            collisions = flow_storage_identity.find_storage_collisions([id1, id2])
            self.assertEqual(len(collisions), 1)


if __name__ == "__main__":
    unittest.main()

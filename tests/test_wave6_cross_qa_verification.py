from __future__ import annotations

import inspect
import json
import tempfile
import unittest
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace

import numpy as np
import pandas as pd

from app import econ_calendar, liquidity_context, llm_audit, map_plan_archive, parquet_store
from app.experimental_flows import (
    ExperimentalFlowConfig,
    ExperimentalFlowRunner,
    check_late_session_setup_e21_exhaustion,
    in_session_window,
)
from app.paper_trading import PaperTradingError
from app.sl_drift import compute_rolling_sl_drift
from app.smc_risk import check_break_even_trigger, compute_open_portfolio_risk
from app.smc_strategy import SMCZone
from scripts import backfill_1y_mt5, backtest_live_parity, build_daily_liquidity_map, purge_old_data, tuning_report, update_smc_params
from tools import agent_bus, agent_hooks
from tools.radartrading_ops import boss_ops, safe_patch


def _make_ohlc(n: int = 30, base: float = 2500.0) -> pd.DataFrame:
    ts = pd.date_range("2026-06-01T00:00:00Z", periods=n, freq="5min", tz="UTC")
    closes = [base + i * 0.5 for i in range(n)]
    return pd.DataFrame(
        {
            "datetime": ts,
            "open": [c - 0.2 for c in closes],
            "high": [c + 1.5 for c in closes],
            "low": [c - 1.5 for c in closes],
            "close": closes,
            "volume": [100.0] * n,
        }
    )


class TestWave6CrossQAVerification(unittest.TestCase):
    def test_backtest_liq_flip_retest_signature_removed_unused_param(self) -> None:
        sig = inspect.signature(backtest_live_parity.backtest_liq_flip_retest_flow)
        self.assertNotIn("failed_pool_cooldown_hours", sig.parameters)

    def test_live_vs_backtest_sl_tp_parity_on_invalid_and_symmetric_inputs(self) -> None:
        cfg = ExperimentalFlowConfig(
            flow_id="X5",
            name="X5",
            symbol="XAUUSDc",
            trigger_tf="5min",
            setup_tf="15min",
            macro_tf="1h",
            poi_kind="fvg_pullback",
            primary_rr=2.0,
        )
        runner = ExperimentalFlowRunner.__new__(ExperimentalFlowRunner)
        runner.config = cfg
        runner._live_executor = None
        t_form = pd.Timestamp("2026-06-01T00:00:00Z")
        valid_zone_buy = SMCZone(lower=2511.5, upper=2513.5, side="buy", kind="fvg", formed_at=t_form)
        valid_zone_sell = SMCZone(lower=2515.5, upper=2517.5, side="sell", kind="fvg", formed_at=t_form)
        short_df = _make_ohlc(10)
        good_df = _make_ohlc(30)

        for df_case in (None, short_df):
            self.assertIsNone(runner._compute_sl_tp("buy", Decimal("2510"), valid_zone_buy, df_case))
            self.assertIsNone(
                backtest_live_parity._compute_live_sl_tp(
                    "XAUUSDc", "X5", "buy", 2510.0, valid_zone_buy, df_case, good_df, good_df,
                    trig_tf="5min", setup_tf="15min", macro_tf="1h",
                    swing_left=cfg.swing_left, buf_mult=cfg.buffer_atr_mult, primary_rr=2.0,
                )
            )

        for bad_entry in (float("nan"), float("inf"), -10.0, 0.0):
            self.assertIsNone(runner._compute_sl_tp("buy", Decimal(str(bad_entry)), valid_zone_buy, good_df))
            self.assertIsNone(
                backtest_live_parity._compute_live_sl_tp(
                    "XAUUSDc", "X5", "buy", bad_entry, valid_zone_buy, good_df, good_df, good_df,
                    trig_tf="5min", setup_tf="15min", macro_tf="1h",
                    swing_left=cfg.swing_left, buf_mult=cfg.buffer_atr_mult, primary_rr=2.0,
                )
            )

        nan_zone = SMCZone(lower=float("nan"), upper=2502.0, side="buy", kind="fvg", formed_at=t_form)
        self.assertIsNone(runner._compute_sl_tp("buy", Decimal("2510"), nan_zone, good_df))
        self.assertIsNone(
            backtest_live_parity._compute_live_sl_tp(
                "XAUUSDc", "X5", "buy", 2510.0, nan_zone, good_df, good_df, good_df,
                trig_tf="5min", setup_tf="15min", macro_tf="1h",
                swing_left=cfg.swing_left, buf_mult=cfg.buffer_atr_mult, primary_rr=2.0,
            )
        )

        live_buy = runner._compute_sl_tp("buy", Decimal("2514.0"), valid_zone_buy, good_df)
        bt_buy = backtest_live_parity._compute_live_sl_tp(
            "XAUUSDc", "X5", "buy", 2514.0, valid_zone_buy, good_df, good_df, good_df,
            trig_tf="5min", setup_tf="15min", macro_tf="1h",
            swing_left=cfg.swing_left, buf_mult=cfg.buffer_atr_mult, primary_rr=2.0,
        )
        self.assertIsNotNone(live_buy)
        self.assertIsNotNone(bt_buy)
        self.assertAlmostEqual(float(live_buy[0]), bt_buy[0], places=4)
        self.assertAlmostEqual(float(live_buy[1]), bt_buy[1], places=4)

        live_sell = runner._compute_sl_tp("sell", Decimal("2514.5"), valid_zone_sell, good_df)
        bt_sell = backtest_live_parity._compute_live_sl_tp(
            "XAUUSDc", "X5", "sell", 2514.5, valid_zone_sell, good_df, good_df, good_df,
            trig_tf="5min", setup_tf="15min", macro_tf="1h",
            swing_left=cfg.swing_left, buf_mult=cfg.buffer_atr_mult, primary_rr=2.0,
        )
        self.assertIsNotNone(live_sell)
        self.assertIsNotNone(bt_sell)
        self.assertAlmostEqual(float(live_sell[0]), bt_sell[0], places=4)
        self.assertAlmostEqual(float(live_sell[1]), bt_sell[1], places=4)

    def test_econ_calendar_build_map_liquidity_context_end_to_end(self) -> None:
        fut_start = (datetime.now(timezone.utc) + timedelta(hours=2)).replace(microsecond=0)
        fut_end = fut_start + timedelta(hours=2)
        holiday_win = {
            "title": "US Bank Holiday",
            "currencies": "USD,EUR",
            "exclude_currencies": "BTC,ETH",
            "start_utc": fut_start.isoformat(),
            "end_utc": fut_end.isoformat(),
            "holiday_tier": "multi_bank",
        }
        cpi_win = {
            "title": "US CPI",
            "currencies": ["USD"],
            "start_utc": fut_start.isoformat(),
            "end_utc": (fut_end + timedelta(minutes=30)).isoformat(),
        }
        validated_holiday = build_daily_liquidity_map._validate_windows([holiday_win])
        self.assertEqual(validated_holiday[0]["currencies"], ["EUR", "USD"])
        self.assertEqual(validated_holiday[0]["exclude_currencies"], ["BTC", "ETH"])
        self.assertEqual(validated_holiday[0]["holiday_tier"], "multi_bank")

        self.assertTrue(
            liquidity_context.window_applies_to_symbol(
                validated_holiday[0], "XAUUSDC", liquidity_context.symbol_currencies("XAUUSDc")
            )
        )
        self.assertFalse(
            liquidity_context.window_applies_to_symbol(
                validated_holiday[0], "BTCUSDC", liquidity_context.symbol_currencies("BTCUSDc")
            )
        )

        merged = econ_calendar._merge_same_slot_window(validated_holiday[0], cpi_win)
        self.assertNotIn("exclude_currencies", merged)
        self.assertTrue(
            liquidity_context.window_applies_to_symbol(
                merged, "BTCUSDC", liquidity_context.symbol_currencies("BTCUSDc")
            )
        )

    def test_downsample_parity_between_parquet_store_and_mt5_backfill(self) -> None:
        base_sec = 1_750_000_000
        raw_dtype = np.dtype(
            [
                ("time_msc", "<i8"),
                ("bid", "<f8"),
                ("ask", "<f8"),
                ("last", "<f8"),
                ("volume", "<f8"),
                ("volume_real", "<f8"),
                ("flags", "<i8"),
            ]
        )
        rows = [
            (base_sec * 1000 + 100, 105.0, 105.2, 0.0, 1.0, 1.0, 0),
            (base_sec * 1000 + 400, 100.0, 100.2, 0.0, 1.0, 1.0, 0),
            ((base_sec + 1) * 1000 + 100, 99.0, 99.2, 0.0, 1.0, 1.0, 0),
            ((base_sec + 1) * 1000 + 500, 104.0, 104.2, 0.0, 1.0, 1.0, 0),
        ]
        raw_arr = np.array(rows, dtype=raw_dtype)
        ticks_dicts = [
            {"time_msc": r[0], "bid": r[1], "ask": r[2], "last": r[3], "volume": r[4], "volume_real": r[5], "flags": r[6]}
            for r in rows
        ]

        live_ds = parquet_store.downsample_per_second_extremes(ticks_dicts)
        bf_ds = backfill_1y_mt5.downsample_raw_ticks_array(
            raw_arr, "XAUUSDC", base_sec * 1000, (base_sec + 2) * 1000
        )
        self.assertEqual(len(live_ds), len(bf_ds))
        self.assertEqual([t["time_msc"] for t in live_ds], bf_ds["time_msc"].tolist())
        self.assertEqual([t["bid"] for t in live_ds], bf_ds["bid"].tolist())

    def test_purge_guards_fail_closed_across_store_and_cli_script(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            store = parquet_store.ParquetTickStore(base_dir=td)
            self.assertEqual(store.purge_older_than(0), 0)
            self.assertEqual(store.purge_older_than(-5), 0)
            self.assertEqual(purge_old_data.purge_parquet_ticks(td, days=0), (0, 0.0))
            self.assertEqual(purge_old_data.purge_old_reports(td, days=0), (0, 0.0))

    def test_strict_bool_consistency_across_llm_audit_safe_patch_and_update_cli(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            d = Path(td)
            saved = llm_audit.save_llm_settings(
                auto_monthly_cli="false",
                auto_daily_cli="0",
                data_dir=d,
            )
            self.assertFalse(saved["auto_monthly_cli"])
            self.assertFalse(saved["auto_daily_cli"])

            self.assertFalse(safe_patch._parse_bool_field("X5", "enabled", "false"))
            self.assertFalse(safe_patch._parse_bool_field("X5", "enabled", "0"))
            self.assertTrue(safe_patch._parse_bool_field("X5", "enabled", "true"))
            with self.assertRaises(ValueError):
                safe_patch._parse_bool_field("X5", "enabled", "maybe")

            with self.assertRaises(ValueError):
                update_smc_params._validate_positive_int("swing_left", 0)

    def test_agent_bus_and_boss_ops_wrapper_stripping_parity(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            paths = agent_bus.BusPaths(root)
            paths.boss_reviews.parent.mkdir(parents=True, exist_ok=True)
            now_iso = datetime.now(timezone.utc).isoformat()
            paths.boss_reviews.write_text(
                json.dumps(
                    {
                        "reviewed_at": now_iso,
                        "status": "ok",
                        "origin_flow_id": "REPLAY:WATCH(MANUAL(X5))",
                        "review": {"decision": "ENTER", "total_score": 82},
                    }
                )
                + "\n",
                encoding="utf-8",
            )
            stripped = boss_ops._strip_boss_flow_wrappers("REPLAY:WATCH(MANUAL(X5))")
            self.assertEqual(stripped, "X5")
            card = agent_bus._load_boss_scorecard(
                paths,
                datetime.now(timezone.utc),
                days=7,
            )
            self.assertIn("X5", card["by_flow"])
            self.assertEqual(card["by_flow"]["X5"]["reviews"], 1)

    def test_agent_bus_parity_lock_requires_journal_after_latest_alert(self) -> None:
        t0 = datetime(2026, 6, 1, 10, 0, tzinfo=timezone.utc)
        t1 = datetime(2026, 6, 1, 12, 0, tzinfo=timezone.utc)
        t2 = datetime(2026, 6, 1, 14, 0, tzinfo=timezone.utc)
        t3 = datetime(2026, 6, 1, 15, 0, tzinfo=timezone.utc)

        existing = {
            "locks": [
                {
                    "flow": "X5",
                    "symbol": "XAUUSDc",
                    "reason": "LOGIC_PARITY_ALERT",
                    "alerts": 1,
                    "since_utc": t0.isoformat(),
                    "last_alert_utc": t0.isoformat(),
                    "parity_run_id": "run_1",
                    "last_alert_run_id": "run_1",
                }
            ]
        }
        parity_report_newer = {
            "run_id": "run_2",
            "generated_at_utc": t2.isoformat(),
            "per_flow": {"X5": {"LOGIC_PARITY_ALERT": 2}},
        }
        stale_entry = {
            "kind": "parity_investigation",
            "verdict": "ADOPTED",
            "flows": ["X5"],
            "logged_at_utc": t1.isoformat(),
        }
        roster = {"X5": {"flow_id": "X5", "symbol": "XAUUSDc"}}
        locks_after_stale, _, _ = agent_bus.update_locks(
            existing, parity_report_newer, [stale_entry], roster, now=t3
        )
        stale_map = {x["flow"]: x for x in locks_after_stale["locks"]}
        self.assertIn("X5", stale_map)
        self.assertEqual(stale_map["X5"]["alerts"], 2)

        fresh_entry = {
            "kind": "parity_investigation",
            "verdict": "ADOPTED",
            "flows": ["X5"],
            "logged_at_utc": t3.isoformat(),
        }
        locks_after_fresh, _, released = agent_bus.update_locks(
            locks_after_stale, parity_report_newer, [stale_entry, fresh_entry], roster, now=t3
        )
        fresh_map = {x["flow"]: x for x in locks_after_fresh["locks"]}
        self.assertNotIn("X5", fresh_map)
        self.assertEqual(len(released), 1)

    def test_cross_domain_nan_and_boundary_invariants(self) -> None:
        with self.assertRaises(PaperTradingError):
            check_break_even_trigger(
                "buy", Decimal("2500"), Decimal("2490"), Decimal("2515"), offset=Decimal("NaN")
            )
        pos = SimpleNamespace(
            symbol="USDJPYc",
            side="buy",
            volume=Decimal("0.1"),
            entry_price=Decimal("150.0"),
            stop_loss=Decimal("149.0"),
        )
        spec = SimpleNamespace(trade_contract_size=100000, currency_profit="JPY")

        def broken_resolver(_ccy: str, _ref: int) -> float:
            raise RuntimeError("offline")

        risk_res = compute_open_portfolio_risk(
            [pos],
            spec_resolver=lambda _s: spec,
            profit_to_usd_resolver=broken_resolver,
        )
        risk_usd = Decimal(str(risk_res["at_risk_usd"]))
        self.assertLess(risk_usd, Decimal("100"))
        self.assertGreater(risk_usd, Decimal("50"))

        drift = compute_rolling_sl_drift(
            [
                {"outcome": "SL", "closed_at": "2026-06-01T10:00:00+00:00"},
                {"outcome": float("nan"), "closed_at": "2026-06-01T11:00:00+00:00"},
                {"outcome": "NONE", "closed_at": "2026-06-01T12:00:00+00:00"},
                {"outcome": "TP", "closed_at": "2026-06-01T13:00:00+00:00"},
            ],
            min_trades=2,
            min_active_days=1,
        )
        self.assertEqual(drift["n"], 2)
        self.assertAlmostEqual(drift["overall_sl_pct"], 50.0, places=4)

        m = tuning_report.metrics(
            pd.DataFrame([{"r_16": -1.0, "out_16": "SL", "flow": "L1", "side": "buy", "entry_time": pd.Timestamp("2026-06-01T10:00:00Z")}]),
            pd.Timestamp("2026-06-01T12:00:00Z"),
        )
        self.assertAlmostEqual(m["max_dd"], 1.0, places=4)

        self.assertFalse(in_session_window(25, london_ny_only=False, session_start_utc=8, session_end_utc=16))
        self.assertTrue(in_session_window(34, london_ny_only=False, session_start_utc=8, session_end_utc=16))

        blocked, _ = check_late_session_setup_e21_exhaustion(
            pd.Timestamp("NaT"),
            _make_ohlc(30),
            "buy",
            2500.0,
            late_session_start_utc=16,
            max_setup_e21_stretch_atr=1.5,
        )
        self.assertFalse(blocked)

        with tempfile.TemporaryDirectory() as td:
            arch_dir = Path(td)
            map_plan_archive.append_map_plan_snapshot(
                {
                    "generated_at_utc": "2026-06-01T00:00:00+00:00",
                    "symbols": {"XAUUSDc": {"key_levels": []}},
                    "thin_liquidity_windows": [
                        {
                            "title": "Thin",
                            "currencies": ["USD"],
                            "start_utc": "2026-06-01T01:00:00+00:00",
                            "end_utc": "2026-06-01T02:00:00+00:00",
                            "min_pool_score": 0.0,
                        }
                    ],
                },
                archive_dir=arch_dir,
            )
            idx = map_plan_archive.MapPlanArchiveIndex("XAUUSDc", archive_dir=arch_dir)
            self.assertIsNone(idx.get_pools_at(pd.Timestamp("NaT")))

        segs = agent_hooks._split_unquoted_command_segments(
            "git status && .venv\\Scripts\\python.exe scripts/backtest_live_parity.py"
        )
        self.assertEqual(len(segs), 2)
        self.assertIn("backtest_live_parity.py", segs[1])


if __name__ == "__main__":
    unittest.main()

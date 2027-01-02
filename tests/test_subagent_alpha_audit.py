from __future__ import annotations

from dataclasses import asdict, replace
from datetime import datetime, timedelta, timezone
from decimal import Decimal
import json
import os
from pathlib import Path
import queue
import sqlite3
import subprocess
import tempfile
from types import SimpleNamespace
from typing import Any
import unittest
from unittest.mock import patch

from fastapi.testclient import TestClient
import numpy as np
import pandas as pd

from app.boss_flow import BossFlowManager, run_signal_review_with_agy
from app.config import Settings
from app.config_ledger import (
    append_config_ledger_entry,
    read_config_ledger,
    reconstruct_pit_config_at_msc,
    strategy_hash_for_dict,
)
from app.effective_config import resolve_effective_config_snapshot
from app.experimental_flows import (
    DEFAULT_EXPERIMENTAL_FLOWS,
    ExperimentalFlowConfig,
    ExperimentalFlowRunner,
    _get_live_pit_external_pools,
    _load_legacy_json_flow_overrides,
    read_db_flow_overrides_readonly,
)
from app.indicators import resample_ticks, zigzag
from app.lifecycle_contract import is_sl_not_widened
from app.liquidity import _compute_swings, _weekly_fib_levels, build_snapshot
from app import liquidity_context
from app.llm_audit import extract_patch_from_markdown, run_monthly_audit_pipeline_if_due, save_llm_settings
import app.main as main_mod
from app.paper_store import PaperStore
from app.paper_trading import PaperPosition, PaperTrade
from app.routine_state import _flow_strategy_hash
from app.sl_drift import compute_rolling_sl_drift
from app.smc_data_quality import filter_strategy_bars
from app.smc_risk import check_consecutive_losses, classify_close_outcome, compute_open_portfolio_risk
from app.smc_strategy import LiquidityPool, determine_structure_bias
from app.vector_core import (
    CanonicalTradeLedger,
    DailyCumulativeRLedger,
    MmapBundle,
    PriceStreamTensor,
    batch_compute_trade_excursions,
    compute_candle_microstructure,
    dataframe_to_ohlcv_tensor,
    load_tick_arrays,
    timeframe_to_ms,
)
import scripts.backtest_live_parity as bt_mod
from scripts.build_daily_liquidity_map import _to_utc as map_to_utc
from scripts.portfolio_replay import replay_portfolio
from scripts import research_journal as rj_mod
from tools import agent_bus
from tools import parity_drift_audit as pda_mod
from tools.radartrading_ops import safe_patch


def _make_bars(start_iso: str, n: int, freq: str = "5min", base: float = 2000.0) -> pd.DataFrame:
    dts = pd.date_range(start_iso, periods=n, freq=freq, tz="UTC")
    rows = []
    for i, ts in enumerate(dts):
        o = base + i * 0.5
        c = o + (0.8 if i % 2 == 0 else -0.4)
        h = max(o, c) + 1.2
        l = min(o, c) - 1.0
        rows.append(
            {
                "datetime": ts,
                "open": o,
                "high": h,
                "low": l,
                "close": c,
                "volume": 50.0 + i,
            }
        )
    return pd.DataFrame(rows)


class LifecycleAndSlDriftAuditTests(unittest.TestCase):
    def test_is_sl_not_widened_nan_inf_invalid_side_and_symmetry(self) -> None:
        self.assertTrue(is_sl_not_widened("buy", Decimal("100"), Decimal("101")))
        self.assertTrue(is_sl_not_widened("buy", Decimal("100"), Decimal("100")))
        self.assertFalse(is_sl_not_widened("buy", Decimal("100"), Decimal("99.9")))
        self.assertTrue(is_sl_not_widened("sell", Decimal("100"), Decimal("99")))
        self.assertTrue(is_sl_not_widened("sell", Decimal("100"), Decimal("100")))
        self.assertFalse(is_sl_not_widened("sell", Decimal("100"), Decimal("100.1")))
        self.assertTrue(is_sl_not_widened("BUY", 0.0, 100.0))
        self.assertTrue(is_sl_not_widened("SELL", 0.0, 100.0))
        self.assertFalse(is_sl_not_widened("buy", float("nan"), 100.0))
        self.assertFalse(is_sl_not_widened("sell", float("nan"), 100.0))
        self.assertFalse(is_sl_not_widened("buy", 100.0, float("nan")))
        self.assertFalse(is_sl_not_widened("buy", 100.0, float("inf")))
        self.assertFalse(is_sl_not_widened("unknown_side", 100.0, 99.0))
        self.assertFalse(is_sl_not_widened("", 100.0, 105.0))
        self.assertFalse(is_sl_not_widened("buy", None, 100.0))

    def test_sl_drift_handles_overflow_timestamps_booleans_and_naive_iso(self) -> None:
        records = [
            {"entry_utc": True, "outcome": "SL"},
            {"entry_utc": pd.NaT, "outcome": "SL"},
            {"entry_utc": datetime.min, "outcome": "SL"},
            {"entry_utc": 1e30, "outcome": "SL"},
            {"entry_utc": -500, "outcome": "SL"},
            {"entry_utc": "2026-12-01T10:00:00", "outcome": "SL"},
            {"entry_utc": "2026-12-02T10:00:00Z", "outcome": "TP"},
        ]
        res = compute_rolling_sl_drift(records)
        self.assertEqual(res["n"], 2)
        self.assertEqual(res["sl_cnt"], 1)


class IndicatorsAndDataQualityAuditTests(unittest.TestCase):
    def test_resample_ticks_missing_optional_columns_and_bad_bids(self) -> None:
        df_missing_ba = pd.DataFrame({"time_msc": [1_700_000_000_000]})
        out_empty = resample_ticks(df_missing_ba, "1min")
        self.assertTrue(out_empty.empty)

        df_min = pd.DataFrame(
            {
                "datetime": pd.to_datetime(["2026-12-01T00:00:05Z", "2026-12-01T00:00:35Z"], utc=True),
                "bid": [2000.0, 2002.0],
                "ask": [2000.4, 2002.4],
            }
        )
        res = resample_ticks(df_min, "1min")
        self.assertEqual(len(res), 1)
        self.assertAlmostEqual(float(res["open"].iloc[0]), 2000.2)
        self.assertAlmostEqual(float(res["close"].iloc[0]), 2002.2)

    def test_zigzag_nan_recovery_and_symmetry(self) -> None:
        prices_up = [float("nan"), 100.0, float("nan"), 100.1, 100.5, 101.0, 100.2, 99.5, 100.8]
        prices_dn = [100.0 - (p - 100.0) if np.isfinite(p) else float("nan") for p in prices_up]
        df_up = pd.DataFrame({"close": prices_up})
        df_dn = pd.DataFrame({"close": prices_dn})
        sw_up = zigzag(df_up, depth=2, deviation=0.004)
        sw_dn = zigzag(df_dn, depth=2, deviation=0.004)
        self.assertGreaterEqual(len(sw_up), 2)
        self.assertEqual(len(sw_up), len(sw_dn))
        for (_, _, side_u), (_, _, side_d) in zip(sw_up, sw_dn):
            self.assertEqual(side_u, "low" if side_d == "high" else "high")

    def test_filter_strategy_bars_missing_columns_none_and_duplicate_timestamps(self) -> None:
        q_none = filter_strategy_bars(None, "5min")
        self.assertFalse(q_none.ready)
        self.assertTrue(q_none.frame.empty)

        q_missing = filter_strategy_bars(pd.DataFrame({"datetime": ["2026-12-01T00:00:00Z"]}), "5min")
        self.assertFalse(q_missing.ready)

        bars = _make_bars("2026-12-01T00:00:00Z", 12, "5min")
        dup_row = bars.iloc[[2]].copy()
        with_dup = pd.concat([bars.iloc[:3], dup_row, bars.iloc[3:]], ignore_index=True)
        q_dup = filter_strategy_bars(with_dup, "5min", min_clean_bars=8)
        self.assertTrue(q_dup.ready)
        self.assertEqual(len(q_dup.flagged_timestamps), 1)
        self.assertEqual(len(q_dup.frame), 9)

    def test_liquidity_build_snapshot_empty_override_and_compute_swings_parity(self) -> None:
        snap = build_snapshot(pd.DataFrame(), Settings(), symbol="XAUUSDc", frames_override={})
        self.assertEqual(snap.symbol, "XAUUSDc")

        rng = np.random.default_rng(42)
        dts = pd.date_range("2026-12-01T00:00:00Z", periods=80, freq="15min")
        walk = 2500.0 + np.cumsum(rng.normal(0.0, 2.5, size=80))
        df = pd.DataFrame(
            {
                "datetime": dts,
                "open": walk,
                "high": walk + rng.uniform(0.5, 3.0, size=80),
                "low": walk - rng.uniform(0.5, 3.0, size=80),
                "close": walk + rng.normal(0.0, 1.0, size=80),
                "volume": rng.uniform(10.0, 200.0, size=80),
            },
            index=pd.Index(range(500, 580)),
        )
        cfg = Settings()
        sw_fast = _compute_swings(df, cfg)
        df_zero = df.reset_index(drop=True)
        sw_zero = _compute_swings(df_zero, cfg)
        self.assertEqual(len(sw_fast), len(sw_zero))
        for a, z in zip(sw_fast, sw_zero):
            self.assertEqual(a[0], 500 + z[0])
            self.assertAlmostEqual(a[1], z[1])
            self.assertEqual(a[2], z[2])

        df_dt_idx = df_zero.set_index("datetime", drop=False)
        sw_dt = _compute_swings(df_dt_idx, cfg)
        self.assertEqual(len(sw_dt), len(sw_zero))
        for a, z in zip(sw_dt, sw_zero):
            self.assertEqual(a[0], dts[z[0]])
            self.assertAlmostEqual(a[1], z[1])
            self.assertEqual(a[2], z[2])

        df_1d = _make_bars("2026-01-01T00:00:00Z", 160, "1d", base=2400.0)
        w_fibs = _weekly_fib_levels({"1d": df_1d}, cfg)
        self.assertIsInstance(w_fibs, list)


class LiquidityContextAndParityNewsAuditTests(unittest.TestCase):
    def test_check_news_blackout_and_backtest_precompute_exact_parity(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            map_file = Path(td) / "daily_liquidity_map.json"
            payload = {
                "generated_at": "2026-12-01T00:00:00Z",
                "news_blackout_windows": [
                    {
                        "title": "Disabled CPI",
                        "currencies": ["USD"],
                        "start_utc": "2026-12-01T13:00:00Z",
                        "end_utc": "2026-12-01T14:00:00Z",
                        "enabled": False,
                    },
                    {
                        "title": "Naive Timestamp Window",
                        "currency": "USD",
                        "start": "2026-12-01T15:00:00",
                        "end": "2026-12-01T15:30:00",
                        "enabled": True,
                    },
                    {
                        "title": "Symbol Targeted Window",
                        "currencies": [],
                        "symbols": ["XAUUSDc"],
                        "start_utc": "2026-12-01T16:00:00Z",
                        "end_utc": "2026-12-01T16:30:00Z",
                        "enabled": True,
                    },
                    {
                        "title": "Global Empty Filter Window",
                        "currencies": [],
                        "symbols": [],
                        "start_utc": "2026-12-01T17:00:00Z",
                        "end_utc": "2026-12-01T17:30:00Z",
                        "enabled": True,
                    },
                ],
            }
            map_file.write_text(json.dumps(payload), encoding="utf-8")
            liquidity_context.reset_liquidity_map_cache()
            with patch.object(liquidity_context, "DEFAULT_MAP_PATH", map_file):
                liquidity_context.reset_liquidity_map_cache()
                bt_wins = bt_mod._precompute_news_windows_msc("XAUUSDc")
                self.assertEqual(len(bt_wins), 3)

                for probe_iso, expected in (
                    ("2026-12-01T13:30:00Z", False),
                    ("2026-12-01T15:15:00Z", True),
                    ("2026-12-01T16:15:00Z", True),
                    ("2026-12-01T17:15:00Z", True),
                ):
                    ts = pd.Timestamp(probe_iso)
                    live_hit = liquidity_context.check_news_blackout("XAUUSDc", ts, map_path=map_file) is not None
                    bt_hit = bt_mod._check_pit_news_blackout("XAUUSDc", ts, bt_wins)
                    self.assertEqual(live_hit, expected)
                    self.assertEqual(bt_hit, expected)
            liquidity_context.reset_liquidity_map_cache()

    def test_liquidity_context_nat_timestamp_and_nan_price_guards(self) -> None:
        self.assertIsNone(liquidity_context._to_utc_dt(pd.NaT))
        self.assertIsNone(liquidity_context._to_utc_dt("NaT"))
        with tempfile.TemporaryDirectory() as td:
            mp = Path(td) / "map.json"
            mp.write_text(
                json.dumps(
                    {
                        "symbols": {
                            "XAUUSDc": {
                                "key_levels": [
                                    {"kind": "pdh", "side": "sell", "price": float("nan")},
                                    {"kind": "pdl", "side": "buy", "price": 2500.0},
                                ],
                                "avoid_zones": [{"lower": 2490.0, "upper": 2510.0, "min_pool_score": 4.0}],
                            }
                        }
                    },
                    allow_nan=True,
                ),
                encoding="utf-8",
            )
            pools = liquidity_context.get_external_liquidity_pools("XAUUSDc", map_path=mp)
            self.assertEqual(len(pools), 1)
            sc, reason = liquidity_context.get_effective_min_pool_score("XAUUSDc", float("nan"), map_path=mp)
            self.assertIsNone(reason)
            self.assertGreater(sc, 0.0)

    def test_news_and_thin_liquidity_string_currencies_malformed_scope_and_none_score(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            mp = Path(td) / "map_edge.json"
            payload = {
                "generated_at": "2026-12-01T00:00:00Z",
                "news_blackout_windows": [
                    {
                        "title": "String Currency USD",
                        "currencies": "USD",
                        "start_utc": "2026-12-01T10:00:00Z",
                        "end_utc": "2026-12-01T10:30:00Z",
                        "enabled": True,
                    },
                    {
                        "title": "String Symbols CSV",
                        "symbols": "XAUUSDc, BTCUSDc",
                        "start_utc": "2026-12-01T11:00:00Z",
                        "end_utc": "2026-12-01T11:30:00Z",
                        "enabled": True,
                    },
                    {
                        "title": "Malformed Empty Element List",
                        "currencies": [""],
                        "start_utc": "2026-12-01T12:00:00Z",
                        "end_utc": "2026-12-01T12:30:00Z",
                        "enabled": True,
                    },
                    {
                        "title": "Malformed Integer Currencies",
                        "currencies": 123,
                        "start_utc": "2026-12-01T13:00:00Z",
                        "end_utc": "2026-12-01T13:30:00Z",
                        "enabled": True,
                    },
                ],
                "thin_liquidity_windows": [
                    {
                        "title": "Holiday None Score",
                        "currencies": "USD,JPY",
                        "min_pool_score": None,
                        "start_utc": "2026-12-01T10:00:00Z",
                        "end_utc": "2026-12-01T14:00:00Z",
                        "enabled": True,
                    }
                ],
                "symbols": {
                    "XAUUSDc": {
                        "avoid_zones": [
                            {"lower": 2490.0, "upper": 2510.0, "min_pool_score": None, "enabled": True}
                        ]
                    }
                },
            }
            mp.write_text(json.dumps(payload), encoding="utf-8")
            liquidity_context.reset_liquidity_map_cache()
            with patch.object(liquidity_context, "DEFAULT_MAP_PATH", mp):
                liquidity_context.reset_liquidity_map_cache()
                for sym, iso_ts, expected in (
                    ("XAUUSDc", "2026-12-01T10:15:00Z", True),
                    ("EURJPYc", "2026-12-01T10:15:00Z", False),
                    ("BTCUSDc", "2026-12-01T11:15:00Z", True),
                    ("EURUSDc", "2026-12-01T11:15:00Z", False),
                    ("XAUUSDc", "2026-12-01T12:15:00Z", False),
                    ("EURJPYc", "2026-12-01T12:15:00Z", False),
                    ("XAUUSDc", "2026-12-01T13:15:00Z", False),
                    ("EURJPYc", "2026-12-01T13:15:00Z", False),
                ):
                    ts = pd.Timestamp(iso_ts)
                    live_hit = liquidity_context.check_news_blackout(sym, ts, map_path=mp) is not None
                    bt_wins = bt_mod._precompute_news_windows_msc(sym)
                    bt_hit = bt_mod._check_pit_news_blackout(sym, ts, bt_wins)
                    self.assertEqual(live_hit, expected)
                    self.assertEqual(bt_hit, expected)

                sc, note = liquidity_context.get_effective_min_pool_score(
                    "XAUUSDc", 2500.0, "2026-12-01T10:15:00Z", map_path=mp
                )
                self.assertGreaterEqual(sc, 3.5)
                self.assertIsNotNone(note)
            liquidity_context.reset_liquidity_map_cache()


class VectorCoreAuditTests(unittest.TestCase):
    def test_mmap_bundle_close_releases_windows_file_locks(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            bdir = Path(td) / "mmap_win"
            df = _make_bars("2026-12-01T00:00:00Z", 20, "5min")
            tensor = dataframe_to_ohlcv_tensor("XAUUSDc", "5min", df)
            stream = PriceStreamTensor(
                symbol="XAUUSDC",
                spread_cost=0.2,
                slippage_cost=0.0,
                tick_msc=np.array([1000, 2000], dtype=np.int64),
                tick_bid=np.array([2000.0, 2000.5], dtype=np.float64),
                tick_ask=np.array([2000.2, 2000.7], dtype=np.float64),
                sub_msc=np.empty(0, dtype=np.int64),
                sub_bid=np.empty(0, dtype=np.float64),
                sub_ask=np.empty(0, dtype=np.float64),
            )
            real_replace = os.replace
            tries = {"n": 0}

            def _flaky_export_replace(src: Any, dst: Any) -> None:
                tries["n"] += 1
                if tries["n"] < 3:
                    raise PermissionError("transient lock")
                real_replace(src, dst)

            with patch("app.vector_core.market_tensor.os.replace", side_effect=_flaky_export_replace):
                MmapBundle.export(bdir, {"XAUUSDC": {"5min": tensor}}, {"XAUUSDC": stream})
            self.assertEqual(tries["n"], 3)
            self.assertEqual(list(bdir.glob("*.tmp*")), [])

            with MmapBundle.attach(bdir) as bundle:
                t_loaded = bundle.get_ohlcv_tensor("XAUUSDc", "5min")
                s_loaded = bundle.get_stream_tensor("XAUUSDc")
                self.assertIsNotNone(t_loaded)
                self.assertIsNotNone(s_loaded)
                assert t_loaded is not None and s_loaded is not None
                self.assertEqual(t_loaded.size, 20)
            self.assertTrue(t_loaded.empty)
            self.assertEqual(t_loaded.size, 0)
            self.assertEqual(s_loaded.tick_msc.size, 0)
            with self.assertRaises(IndexError):
                _ = float(t_loaded.close[0])
            with self.assertRaises(IndexError):
                _ = float(s_loaded.tick_bid[0])
            with self.assertRaises(RuntimeError):
                bundle.get_ohlcv_tensor("XAUUSDc", "5min")
            with self.assertRaises(RuntimeError):
                bundle.get_stream_tensor("XAUUSDc")
            with self.assertRaises(RuntimeError):
                bundle.get_symbol_frames("XAUUSDc")
            MmapBundle.cleanup(bdir)
            self.assertFalse(bdir.exists())

    def test_timeframe_to_ms_rejects_zero_negative_and_non_digits(self) -> None:
        for bad in ("0min", "0h", "0d", "0w", "0M", "abcmin", "-5min", ""):
            with self.assertRaises(ValueError):
                timeframe_to_ms(bad)

    def test_load_tick_arrays_filters_nan_rows(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            sym_dir = Path(td) / "XAUUSDC"
            sym_dir.mkdir(parents=True)
            pd.DataFrame(
                {
                    "time_msc": [1000.0, float("nan"), 2000.0],
                    "bid": [2000.0, 2001.0, float("nan")],
                    "ask": [2000.2, 2001.2, 2002.2],
                }
            ).to_parquet(sym_dir / "20261201.parquet", index=False)
            t_msc, bid, ask = load_tick_arrays(td, "XAUUSDc")
            self.assertEqual(t_msc.tolist(), [1000])
            self.assertEqual(bid.tolist(), [2000.0])
            self.assertEqual(ask.tolist(), [2000.2])

    def test_event_jump_excursion_ignores_nan_ticks_symmetrically(self) -> None:
        t0 = 1_700_000_000_000
        tk = np.array([t0 + 1000, t0 + 2000, t0 + 3000, t0 + 60_000], dtype=np.int64)
        bid = np.array([100.0, float("nan"), 102.0, 101.5], dtype=np.float64)
        ask = np.array([98.0, float("nan"), 100.0, 98.5], dtype=np.float64)
        stream = PriceStreamTensor(
            symbol="XAUUSDC",
            spread_cost=0.1,
            slippage_cost=0.0,
            tick_msc=tk,
            tick_bid=bid,
            tick_ask=ask,
            sub_msc=np.empty(0, dtype=np.int64),
            sub_bid=np.empty(0, dtype=np.float64),
            sub_ask=np.empty(0, dtype=np.float64),
        )
        res = batch_compute_trade_excursions(
            entries_msc=[t0, t0],
            exits_msc=[t0 + 5000, t0 + 5000],
            sides_is_buy=[True, False],
            entries=[100.0, 100.0],
            sls=[99.0, 101.0],
            tps=[103.0, 97.0],
            risks=[1.0, 1.0],
            r_mults=[-1.0, -1.0],
            outcomes=["SL", "SL"],
            lifecycle_notes=["", ""],
            stream=stream,
        )
        self.assertTrue(np.all(np.isfinite(res["mfe_r"])))
        self.assertTrue(np.all(np.isfinite(res["mae_r"])))
        self.assertAlmostEqual(float(res["mfe_r"][0]), 2.0)
        self.assertAlmostEqual(float(res["mfe_r"][1]), 2.0)
        self.assertTrue(bool(res["post_sl_1r_12h"][0]))
        self.assertTrue(bool(res["post_sl_1r_12h"][1]))

    def test_feature_bank_microstructure_and_trade_ledger_nan_guards(self) -> None:
        o = np.array([100.0, float("nan")])
        h = np.array([105.0, float("nan")])
        l = np.array([95.0, float("nan")])
        c = np.array([100.0, float("nan")])
        a = np.array([2.0, 2.0])
        micro = compute_candle_microstructure(o, h, l, c, a)
        self.assertEqual(float(micro.upper_wick_body_ratio[0]), 99.0)
        self.assertEqual(float(micro.upper_wick_body_ratio[1]), 0.0)

        with self.assertRaises(ValueError):
            DailyCumulativeRLedger.from_events([1000, 2000], [1.0])

        led_nan = DailyCumulativeRLedger.from_events([1000, 2000], [1.5, float("nan")])
        self.assertAlmostEqual(led_nan.realized_r_at(2500), 1.5)

        df_tr = pd.DataFrame(
            {
                "flow_id": [None],
                "symbol": [None],
                "side": ["buy"],
                "entry_utc": ["2026-12-01T00:00:00Z"],
                "exit_utc": ["2026-12-01T01:00:00Z"],
                "entry": [100.0],
                "sl": [99.0],
                "tp": [102.0],
                "r_mult": [2.0],
                "outcome": [None],
            }
        )
        ctl = CanonicalTradeLedger.from_dataframe(df_tr)
        self.assertEqual(ctl.flow_id[0], "")
        self.assertEqual(ctl.symbol[0], "")
        self.assertEqual(ctl.outcome[0], "")


class BossFlowAndLlmAuditTests(unittest.TestCase):
    def test_boss_flow_timeout_full_queue_cooldown_and_sell_no_sl_be(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            pfile = root / "AI_Signal_Review.md"
            pfile.write_text("Prompt", encoding="utf-8")
            with patch("app.boss_flow.shutil.which", return_value="agy.exe"), patch(
                "app.boss_flow.subprocess.run",
                side_effect=subprocess.TimeoutExpired(cmd=["agy"], timeout=5),
            ):
                with self.assertRaisesRegex(ValueError, "timeout"):
                    run_signal_review_with_agy({"signal_id": "s1"}, prompt_path=pfile, timeout_seconds=5)

            boss = BossFlowManager(
                settings=Settings(),
                root_dir=root,
                data_dir=root / "data",
                prompt_path=pfile,
                max_queue_size=1,
                runner=lambda _p, **_kw: {"decision": "NO_SETUP", "total_score": 0},
            )
            boss._worker = SimpleNamespace(is_alive=lambda: True)
            boss._queue = queue.Queue(maxsize=1)
            boss._queue.put_nowait({"flow_id": "DUMMY", "payload": {"symbol": "BTCUSDc"}})
            dropped = boss.enqueue_entry({"flow_id": "X1", "payload": {"symbol": "XAUUSDc", "signal_id": "X1:drop"}})
            self.assertFalse(dropped)
            self.assertNotIn("xauusdc", boss._last_enqueue_mono_by_symbol)

            updates: list[tuple[str, Decimal]] = []
            sell_no_sl = SimpleNamespace(
                position_id="s-nosl",
                symbol="XAUUSDc",
                side="sell",
                entry_price=Decimal("2500.0"),
                stop_loss=Decimal("0"),
                take_profit=Decimal("2480.0"),
            )
            boss.store = SimpleNamespace(
                get_open_positions=lambda: [sell_no_sl],
                update_position_stop_loss=lambda pid, sl: updates.append((pid, sl)),
            )
            boss._initial_risk_by_id["s-nosl"] = Decimal("10.0")
            boss._manage_break_even_on_tick(
                SimpleNamespace(symbol="XAUUSDc", bid=Decimal("2488.0"), ask=Decimal("2489.0"))
            )
            self.assertEqual(updates, [("s-nosl", Decimal("2500.0"))])

            boss.store = SimpleNamespace(get_open_positions=lambda: [])
            bad_nan = boss._execute_boss_entry(
                {"symbol": "XAUUSDc", "current_price": {"bid": 2500.0, "ask": 2500.2}},
                {
                    "decision": "ENTER_NOW",
                    "total_score": float("nan"),
                    "setup": {"side": "buy", "stop_loss": 2490.0, "take_profit": 2520.0},
                },
            )
            self.assertFalse(bad_nan["executed"])
            self.assertEqual(bad_nan["reason"], "invalid_total_score")

            with patch("app.liquidity_context.check_news_blackout", return_value=None):
                sub_tick_buy = boss._execute_boss_entry(
                    {"symbol": "XAUUSDc", "current_price": {"bid": 2500.00, "ask": 2500.00}},
                    {
                        "decision": "ENTER_NOW",
                        "total_score": 90,
                        "setup": {"side": "buy", "stop_loss": 2499.999, "take_profit": 2510.00},
                    },
                )
                self.assertFalse(sub_tick_buy["executed"])
                self.assertEqual(sub_tick_buy["reason"], "invalid_sl_tp_vs_current_price")

                sub_tick_sell = boss._execute_boss_entry(
                    {"symbol": "XAUUSDc", "current_price": {"bid": 2500.00, "ask": 2500.00}},
                    {
                        "decision": "ENTER_NOW",
                        "total_score": 90,
                        "setup": {"side": "sell", "stop_loss": 2500.001, "take_profit": 2490.00},
                    },
                )
                self.assertFalse(sub_tick_sell["executed"])
                self.assertEqual(sub_tick_sell["reason"], "invalid_sl_tp_vs_current_price")

            updates_buy: list[tuple[str, Decimal]] = []
            buy_no_sl = SimpleNamespace(
                position_id="b-nosl",
                symbol="XAUUSDc",
                side="buy",
                entry_price=Decimal("2500.0"),
                stop_loss=Decimal("0"),
                take_profit=Decimal("2520.0"),
            )
            boss.store = SimpleNamespace(
                get_open_positions=lambda: [buy_no_sl],
                update_position_stop_loss=lambda pid, sl: updates_buy.append((pid, sl)),
            )
            boss._initial_risk_by_id["b-nosl"] = Decimal("10.0")
            boss._manage_break_even_on_tick(
                SimpleNamespace(symbol="XAUUSDc", bid=Decimal("NaN"), ask=Decimal("2515.0"))
            )
            self.assertEqual(updates_buy, [])
            boss._manage_break_even_on_tick(
                SimpleNamespace(symbol="XAUUSDc", bid=Decimal("2512.0"), ask=Decimal("2512.2"))
            )
            self.assertEqual(updates_buy, [("b-nosl", Decimal("2500.0"))])

            real_b_rep = os.replace
            b_cnt = {"n": 0}

            def _flaky_boss_rep(src: Any, dst: Any) -> None:
                b_cnt["n"] += 1
                if b_cnt["n"] == 1:
                    raise PermissionError("boss cfg lock")
                real_b_rep(src, dst)

            with patch("app.boss_flow.os.replace", side_effect=_flaky_boss_rep):
                b_cfg = boss.update_config(min_score=82)
            self.assertEqual(b_cfg["min_score"], 82)
            self.assertEqual(list((root / "data").glob("*.tmp*")), [])

    def test_llm_audit_extract_patch_crlf_and_monthly_pipeline_fail_safe(self) -> None:
        md_crlf = "Header\r\n```json:radartrading_patch\r\n{\"summary\": \"ok\", \"plan_overrides\": {}}\r\n  ```\r\n"
        patch_obj = extract_patch_from_markdown(md_crlf)
        self.assertIsNotNone(patch_obj)
        assert patch_obj is not None
        self.assertEqual(patch_obj["summary"], "ok")

        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            data_dir = root / "data"
            due_dt = datetime(2026, 12, 1, 3, 0, tzinfo=timezone.utc)
            with patch("scripts.monthly_strategy_audit.run_and_save_audit_report"), patch(
                "app.llm_audit.run_llm_monthly_analysis",
                return_value={"status": "error", "message": "missing file"},
            ):
                res = run_monthly_audit_pipeline_if_due(now_dt=due_dt, root_dir=root, data_dir=data_dir)
            self.assertEqual(res["status"], "error")
            settings_file = data_dir / "llm_settings.json"
            self.assertFalse(settings_file.exists())

            real_rep = os.replace
            cnt = {"n": 0}

            def _flaky_rep(src: Any, dst: Any) -> None:
                cnt["n"] += 1
                if cnt["n"] == 1:
                    raise PermissionError("win lock")
                real_rep(src, dst)

            with patch("app.llm_audit.os.replace", side_effect=_flaky_rep):
                saved = save_llm_settings(model="gemini-test", auto_monthly_cli=True, data_dir=data_dir)
            self.assertEqual(saved["model"], "gemini-test")
            self.assertEqual(list(data_dir.glob("*.tmp*")), [])


class SmcStrategyRiskAndReplayAuditTests(unittest.TestCase):
    def test_determine_structure_bias_buy_sell_symmetry(self) -> None:
        buy_prices = [100, 105, 102, 101, 103, 108, 105, 104, 106, 112, 109, 100]
        sell_prices = [200 - (p - 100) for p in buy_prices]
        n = len(buy_prices)
        dts = pd.date_range("2026-12-01T00:00:00Z", periods=n, freq="1h")
        df_buy = pd.DataFrame(
            {
                "datetime": dts,
                "open": buy_prices,
                "high": [p + 0.5 for p in buy_prices],
                "low": [p - 0.5 for p in buy_prices],
                "close": buy_prices,
            }
        )
        df_sell = pd.DataFrame(
            {
                "datetime": dts,
                "open": sell_prices,
                "high": [p + 0.5 for p in sell_prices],
                "low": [p - 0.5 for p in sell_prices],
                "close": sell_prices,
            }
        )
        b_bias = determine_structure_bias(df_buy, left=1, right=1)
        s_bias = determine_structure_bias(df_sell, left=1, right=1)
        self.assertEqual(b_bias, "sell")
        self.assertEqual(s_bias, "buy")

        df_nan_inf = df_buy.copy()
        df_nan_inf.loc[df_nan_inf.index[-1], "close"] = float("nan")
        df_nan_inf.loc[df_nan_inf.index[-2], "close"] = float("inf")
        with np.errstate(invalid="raise"):
            safe_bias = determine_structure_bias(df_nan_inf, left=1, right=1)
        self.assertEqual(safe_bias, "buy")

    def test_smc_risk_nan_pnl_and_portfolio_replay_nan_r_mult(self) -> None:
        trades = [
            SimpleNamespace(realized_pnl=Decimal("NaN"), closed_at_msc=3000),
            SimpleNamespace(realized_pnl=Decimal("-5.0"), closed_at_msc=2000),
            SimpleNamespace(realized_pnl=Decimal("-4.0"), closed_at_msc=1000),
        ]
        in_cd, cnt, rem = check_consecutive_losses(trades, max_losses=2, cooldown_ms=5000, current_time_msc=4000)
        self.assertTrue(in_cd)
        self.assertEqual(cnt, 2)
        self.assertEqual(rem, 3000)
        self.assertEqual(classify_close_outcome("stop_loss", float("nan")), "break_even")
        risk_inf = compute_open_portfolio_risk(
            [{"symbol": "XAUUSDc", "side": "buy", "volume": 0.1, "entry_price": 2500.0, "stop_loss": 2490.0}],
            equity_usd=float("inf"),
        )
        self.assertIsNone(risk_inf["at_risk_pct_equity"])
        risk_nan = compute_open_portfolio_risk(
            [{"symbol": "XAUUSDc", "side": "buy", "volume": 0.1, "entry_price": 2500.0, "stop_loss": 2490.0}],
            equity_usd=float("nan"),
        )
        self.assertIsNone(risk_nan["at_risk_pct_equity"])

        sim_trs = [
            SimpleNamespace(
                symbol="XAUUSDc",
                flow_id="X1",
                side="buy",
                entry_utc="2026-12-01T01:00:00Z",
                exit_utc="2026-12-01T02:00:00Z",
                outcome="SL",
                r_mult=float("nan"),
                tick_exact=True,
            ),
            SimpleNamespace(
                symbol="XAUUSDc",
                flow_id="X1",
                side="sell",
                entry_utc="2026-12-01T03:00:00Z",
                exit_utc="2026-12-01T04:00:00Z",
                outcome="TP",
                r_mult=1.5,
                tick_exact=True,
            ),
        ]
        rep = replay_portfolio(sim_trs, start_equity=1000.0)
        self.assertTrue(np.isfinite(rep.final_equity))
        self.assertAlmostEqual(rep.net_r_accepted, 1.5)

    def test_experimental_flow_pit_external_pools_and_map_to_utc(self) -> None:
        bad_df = pd.DataFrame({"datetime": ["invalid-date", "2026-12-01T00:00:00Z"], "close": [1.0, 2.0]})
        cleaned = map_to_utc(bad_df)
        self.assertEqual(len(cleaned), 1)
        self.assertTrue(map_to_utc(pd.DataFrame({"close": [1.0]})).empty)

        with tempfile.TemporaryDirectory() as td:
            cfg = ExperimentalFlowConfig(
                flow_id="X2",
                name="Test X2",
                poi_kind="liq_breakout",
                symbol="XAUUSDc",
                trigger_tf="5min",
                setup_tf="15min",
                macro_tf="1h",
                htf_bias_tf="2h",
                db_path=str(Path(td) / "x2.db"),
            )
            runner = ExperimentalFlowRunner(cfg, SimpleNamespace(connected=False), Settings())
            future_pool = LiquidityPool(
                kind="pdh",
                price=2050.0,
                side="sell",
                formed_at=pd.Timestamp("2026-12-05T00:00:00Z"),
                score=3.5,
            )
            past_pool = LiquidityPool(
                kind="pdh",
                price=2010.0,
                side="sell",
                formed_at=pd.Timestamp("2026-11-30T00:00:00Z"),
                score=3.5,
            )
            trig_df = _make_bars("2026-12-01T08:00:00Z", 45, "5min")
            setup_df = _make_bars("2026-11-30T00:00:00Z", 50, "15min")
            macro_df = _make_bars("2026-11-25T00:00:00Z", 50, "1h")
            htf_2h = _make_bars("2026-11-20T00:00:00Z", 50, "2h")
            runner._latest_closed_frames = {"2h": htf_2h, "1h": macro_df, "15min": setup_df, "5min": trig_df}
            with patch("app.liquidity_context.get_external_liquidity_pools", return_value=[future_pool, past_pool]):
                pit_filtered = _get_live_pit_external_pools(
                    "XAUUSDc",
                    pd.Timestamp("2026-12-05T00:00:00Z"),
                    htf_2h,
                )
                self.assertEqual([p.price for p in pit_filtered], [2010.0])
                runner._evaluate_liq_breakout(
                    quote=None,
                    trig_df=trig_df,
                    setup_df=setup_df,
                    macro_df=macro_df,
                    macro_bias="buy",
                    latest_ts=pd.Timestamp(trig_df.iloc[-1]["datetime"]),
                    allow_open=False,
                    use_live=False,
                    origin_tag="auto_x2",
                )
            self.assertNotIn("2050.00", runner._latest_status)


class TestAlphaCrossAuditsBetaConfigAndCache(unittest.TestCase):
    def test_pit_reconstruction_same_ms_multi_hop_same_key_and_added_removed_keys(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            ledger = Path(td) / "pit_multi.jsonl"
            t_same = datetime(2026, 5, 1, 10, 0, 0, tzinfo=timezone.utc)
            t_later = t_same + timedelta(seconds=30)
            c0 = {"flow_id": "X5", "symbol": "XAUUSDc", "displacement_mult": 0.50, "swing_left": 2}
            c1 = {"flow_id": "X5", "symbol": "XAUUSDc", "displacement_mult": 0.65, "swing_left": 2, "extra_k": 10}
            c2 = {"flow_id": "X5", "symbol": "XAUUSDc", "displacement_mult": 0.80, "swing_left": 3, "extra_k": 20}
            c3 = {"flow_id": "X5", "symbol": "XAUUSDc", "displacement_mult": 0.50, "swing_left": 3}

            append_config_ledger_entry(
                flow_id="X5", symbol="XAUUSDc", old_cfg=c0, new_cfg=c1, actor="hop1",
                ledger_path=ledger, dedupe_window_sec=0.0, now_utc=t_same,
            )
            append_config_ledger_entry(
                flow_id="X5", symbol="XAUUSDc", old_cfg=c1, new_cfg=c2, actor="hop2",
                ledger_path=ledger, dedupe_window_sec=0.0, now_utc=t_same,
            )
            append_config_ledger_entry(
                flow_id="X5", symbol="XAUUSDc", old_cfg=c2, new_cfg=c3, actor="hop3",
                ledger_path=ledger, dedupe_window_sec=0.0, now_utc=t_later,
            )
            rows = read_config_ledger(ledger_path=ledger, flow_id="X5")
            self.assertEqual(len(rows), 3)
            t_same_ms = int(round(t_same.timestamp() * 1000.0))
            t_later_ms = int(round(t_later.timestamp() * 1000.0))

            pit_before = reconstruct_pit_config_at_msc(c3, rows, t_same_ms - 1, flow_id="X5")
            self.assertEqual(pit_before["displacement_mult"], 0.50)
            self.assertEqual(pit_before["swing_left"], 2)
            self.assertNotIn("extra_k", pit_before)

            pit_at_same = reconstruct_pit_config_at_msc(c3, rows, t_same_ms, flow_id="X5")
            self.assertEqual(pit_at_same["displacement_mult"], 0.80)
            self.assertEqual(pit_at_same["swing_left"], 3)
            self.assertEqual(pit_at_same["extra_k"], 20)

            pit_after = reconstruct_pit_config_at_msc(c3, rows, t_later_ms, flow_id="X5")
            self.assertEqual(pit_after["displacement_mult"], 0.50)
            self.assertEqual(pit_after["swing_left"], 3)
            self.assertNotIn("extra_k", pit_after)

    def test_effective_config_clone_isolation_and_experimental_last_good_deepcopy(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            (root / "configs").mkdir(parents=True)
            seed_file = root / "configs" / "flows_seed.json"
            seed_payload = {c.flow_id.upper(): asdict(c) for c in DEFAULT_EXPERIMENTAL_FLOWS}
            seed_file.write_text(json.dumps(seed_payload), encoding="utf-8")

            s1 = resolve_effective_config_snapshot(root_dir=root)
            f1 = s1.get("X5")
            assert f1 is not None
            orig_disp = f1.config.displacement_mult
            object.__setattr__(f1.config, "displacement_mult", 99.99)

            s2 = resolve_effective_config_snapshot(root_dir=root)
            f2 = s2.get("X5")
            assert f2 is not None
            self.assertEqual(f2.config.displacement_mult, orig_disp)

            ov1 = _load_legacy_json_flow_overrides(root, config_paths=(seed_file,))
            ov1["X5"]["displacement_mult"] = 77.77
            seed_file.write_text("[1, 2, 3]", encoding="utf-8")
            ov_fallback = _load_legacy_json_flow_overrides(root, config_paths=(seed_file,))
            self.assertEqual(ov_fallback["X5"]["displacement_mult"], orig_disp)

            db_p = root / "data" / "paper_trading.sqlite3"
            store = PaperStore(db_p)
            store.initialize()
            x5_db = dict(seed_payload["X5"], displacement_mult=1.11)
            store.save_experimental_flow_config("X5", x5_db)
            db_ov1 = read_db_flow_overrides_readonly(db_p)
            db_ov1["X5"]["displacement_mult"] = 88.88
            conn = sqlite3.connect(str(db_p))
            try:
                conn.execute("UPDATE experimental_flow_configs SET config_json = '[1,2]' WHERE flow_id = 'X5'")
                conn.commit()
            finally:
                conn.close()
            db_ov_fb = read_db_flow_overrides_readonly(db_p)
            self.assertEqual(db_ov_fb["X5"]["displacement_mult"], 1.11)


class TestAlphaCrossAuditsBetaHttpAndSecurity(unittest.TestCase):
    def test_ipv6_loopback_testclient_xff_chain_and_dynamic_api_key_rotation(self) -> None:
        self.assertTrue(main_mod._is_loopback_host("127.0.0.1"))
        self.assertTrue(main_mod._is_loopback_host("127.0.0.99"))
        self.assertTrue(main_mod._is_loopback_host("::1"))
        self.assertTrue(main_mod._is_loopback_host("[::1]"))
        self.assertTrue(main_mod._is_loopback_host("::1%lo0"))
        self.assertTrue(main_mod._is_loopback_host("localhost"))
        self.assertTrue(main_mod._is_loopback_host("testclient"))
        self.assertFalse(main_mod._is_loopback_host("100.101.60.111"))

        self.assertTrue(main_mod._is_trusted_xff_chain(None))
        self.assertFalse(main_mod._is_trusted_xff_chain(""))
        self.assertFalse(main_mod._is_trusted_xff_chain(" , "))
        self.assertTrue(main_mod._is_trusted_xff_chain("100.64.0.10, ::1"))
        self.assertTrue(main_mod._is_trusted_xff_chain("fd7a:115c:a1e0::5, 127.0.0.1"))
        self.assertFalse(main_mod._is_trusted_xff_chain("1.1.1.1, 100.64.0.10"))

        remote_client = TestClient(main_mod.app, client=("198.51.100.25", 52000))
        with patch.dict(os.environ, {"API_KEY": "key-alpha-1", "RADAR_REMOTE_PIN": ""}, clear=False):
            r_denied = remote_client.post("/api/boss/config", json={"min_score": 80})
            self.assertEqual(r_denied.status_code, 403)
            r_old = remote_client.get("/api/boss/status", headers={"X-Radar-Key": "key-alpha-1"})
            self.assertEqual(r_old.status_code, 200)
        with patch.dict(os.environ, {"API_KEY": "key-alpha-2", "RADAR_REMOTE_PIN": "999111"}, clear=False):
            r_stale_key = remote_client.get("/api/boss/status", headers={"X-Radar-Key": "key-alpha-1"})
            self.assertEqual(r_stale_key.status_code, 403)
            r_new_key = remote_client.get("/api/boss/status", headers={"X-Radar-Key": "key-alpha-2"})
            self.assertEqual(r_new_key.status_code, 200)


class TestAlphaCrossAuditsBetaAgentBusAndLifecycle(unittest.TestCase):
    def test_missing_vs_corrupt_locks_fail_closed_and_partial_close_boss_scorecard_r(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            (root / "configs").mkdir(parents=True)
            (root / "configs" / "flows_seed.json").write_text(
                json.dumps({c.flow_id.upper(): asdict(c) for c in DEFAULT_EXPERIMENTAL_FLOWS}),
                encoding="utf-8",
            )
            self.assertEqual(agent_bus.find_blocking_locks(root, flow="X5"), [])

            locks_file = root / "data" / "agent_bus" / "locks.json"
            locks_file.parent.mkdir(parents=True, exist_ok=True)
            locks_file.write_text("{corrupt-json", encoding="utf-8")
            with self.assertRaises(RuntimeError) as ctx:
                safe_patch.apply_verified_flow_update(
                    "X5",
                    {"displacement_mult": 0.72},
                    root_dir=root,
                    require_ab_pass=False,
                    hot_reload=False,
                )
            self.assertIn("fail-closed", str(ctx.exception))
            locks_file.unlink()

            db_p = root / "data" / "xau_x5_paper_trading.sqlite3"
            store = PaperStore(db_p)
            store.initialize()
            pos = PaperPosition(
                position_id="p_partial_runner",
                symbol="XAUUSDc",
                side="buy",
                volume=Decimal("0.10"),
                entry_price=Decimal("2500.00"),
                stop_loss=Decimal("2490.00"),
                take_profit=Decimal("2518.00"),
                opened_at_msc=1_750_000_000_000,
                margin_used=Decimal("25.00"),
            )
            store.open_position(pos, origin="auto_x5")
            store.save_position_lifecycle("p_partial_runner", initial_risk=Decimal("10.00"))
            store.realize_partial_close(
                "p_partial_runner",
                remaining_volume=Decimal("0.05"),
                realized_partial_pnl=Decimal("0.80"),
                stop_loss=Decimal("2500.00"),
                take_profit=Decimal("2526.00"),
                partial_exit_price=Decimal("2516.00"),
                partial_closed_at_msc=1_750_001_000_000,
            )
            runner_pos = replace(
                pos,
                volume=Decimal("0.05"),
                stop_loss=Decimal("2500.00"),
                take_profit=Decimal("2526.00"),
                margin_used=Decimal("12.50"),
            )
            close_tr = PaperTrade(
                position=runner_pos,
                exit_price=Decimal("2500.00"),
                closed_at_msc=1_750_002_000_000,
                reason="stop_loss",
                realized_pnl=Decimal("0.00"),
            )
            store.close_position("p_partial_runner", close_tr, aggregate_partial=True)

            outcomes = agent_bus._read_closed_trade_outcomes_readonly(root / "data")
            self.assertIn("p_partial_runner", outcomes)
            self.assertAlmostEqual(outcomes["p_partial_runner"]["r_mult"], 0.80, places=3)
            self.assertAlmostEqual(outcomes["p_partial_runner"]["pnl"], 0.80, places=3)
            self.assertTrue(outcomes["p_partial_runner"]["win"])

            now_dt = datetime(2026, 6, 15, 12, 0, 0, tzinfo=timezone.utc)
            (root / "data" / "boss_reviews.jsonl").write_text(
                json.dumps(
                    {
                        "reviewed_at": "2026-06-14T10:00:00Z",
                        "status": "ok",
                        "flow_id": "X5",
                        "signal_id": "X5:p_partial_runner",
                        "review": {"decision": "NO_SETUP", "total_score": 45, "strongest_reason_against": "chop"},
                    }
                )
                + "\n",
                encoding="utf-8",
            )
            sc = agent_bus._load_boss_scorecard(agent_bus.BusPaths(root), now_dt)
            self.assertEqual(sc["global"]["veto_matched_n"], 1)
            self.assertEqual(sc["global"]["veto_missed_win"], 1)
            self.assertAlmostEqual(sc["global"]["veto_net_saved_r"], -0.80, places=2)


class TestAlphaCrossAuditsBetaParityAndEpochs(unittest.TestCase):
    def test_strategy_hash_equivalence_and_roundtrip_intermediate_trade_migration(self) -> None:
        for cfg in DEFAULT_EXPERIMENTAL_FLOWS:
            d1 = asdict(cfg)
            d2 = dict(
                d1,
                enabled=not cfg.enabled,
                live_mode=not cfg.live_mode,
                name="Renamed Operational Label",
                db_path="data/other_override.sqlite3",
                initial_balance=99999.0,
            )
            h_ledger_1 = strategy_hash_for_dict(d1)
            h_ledger_2 = strategy_hash_for_dict(d2)
            h_routine = _flow_strategy_hash(d2)
            h_journal = rj_mod.strategy_hash(rj_mod._json_normalize(d2))
            self.assertEqual(h_ledger_1, h_ledger_2)
            self.assertEqual(h_ledger_1, h_routine)
            self.assertEqual(h_ledger_1, h_journal)

        t_a = 1_750_000_000_000
        t_mig_ab = t_a + 10_000
        t_b_trade = t_a + 20_000
        t_mig_ba = t_a + 30_000
        t_gen = t_a + 40_000
        tf_ev = {
            "config_migrations": {
                "X5": [
                    {
                        "time_msc": t_mig_ab,
                        "old_hash": "hash_state_aaaa",
                        "new_hash": "hash_state_bbbb",
                        "changed_keys": ["displacement_mult"],
                        "logged_at": "2026-06-01T10:01:00+00:00",
                    },
                    {
                        "time_msc": t_mig_ba,
                        "old_hash": "hash_state_bbbb",
                        "new_hash": "hash_state_aaaa",
                        "changed_keys": ["displacement_mult"],
                        "logged_at": "2026-06-01T10:03:00+00:00",
                    },
                ]
            }
        }
        self.assertIsNone(
            pda_mod._check_provable_config_ledger_migration_at_msc(
                "X5", t_a, tf_ev, manifest_gen_msc=t_gen
            )
        )
        mid_reason = pda_mod._check_provable_config_ledger_migration_at_msc(
            "X5", t_b_trade, tf_ev, manifest_gen_msc=t_gen
        )
        self.assertIsNotNone(mid_reason)
        assert mid_reason is not None
        self.assertIn("hash_state_bbbb->hash_state_aaaa", mid_reason)


if __name__ == "__main__":
    unittest.main()

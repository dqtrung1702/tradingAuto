from __future__ import annotations

import json
import math
import os
import subprocess
import sys
import tempfile
import threading
import unittest
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

import numpy as np
import pandas as pd
from fastapi import HTTPException

from app.config import Settings
from app.symbol_specs import CENT_SYMBOL_SPECS
from app.smc_strategy import LiquidityPool, TrendOrigin, _classify_trend_phase, check_smart_antitrap_shield
from app.liquidity_context import (
    adjust_tp_for_htf_barriers,
    check_htf_wall_room_gate,
    select_tiered_clear_path_dol_target,
)
from app.main import _read_monthly_audit_payload
from app.map_plan_archive import MapPlanArchiveIndex, MapPlanAvoidZoneArchiveIndex
from app.market_data import MT5MarketDataService, MarketDataError
from app.paper_api import PaperTradingService, _snap_price
from app.paper_trading import Quote, SymbolSpec
from app.parquet_store import ParquetTickStore, _mid_price
from app.plan_api import AddNewsBlackoutRequest, _safe_level_price, add_news_blackout
from app.position_close_review import (
    _compute_post_entry_excursion,
    should_execute_position_close,
)
from app.trading_report import _estimate_r
from app.tuning_journal import read_events
from app.vector_core.market_tensor import (
    PriceStreamTensor,
    slice_price_stream_after,
    slice_price_stream_after_with_mask,
)
from app.vector_core.trade_ledger import (
    CanonicalTradeLedger,
    compute_vector_sl_drift_from_arrays,
)
from scripts.backtest_live_parity import (
    _sim_forward_live_parity,
    _snap_dec,
)
from scripts.portfolio_replay import replay_portfolio
from scripts.purge_old_data import purge_stale_vector_mmap
from scripts.research_journal import append_entry
from scripts.tuning_common import read_json, read_jsonl
from tools.radartrading_ops.boss_ops import _simulate_setup_forward_ohlc
from tools.radartrading_ops.diagnostics import _serialize_bars
from tools.radartrading_ops.file_io import (
    _is_pid_alive,
    append_jsonl_lines_locked,
    atomic_write_text,
)

ROOT = Path(__file__).resolve().parent.parent


class TestWave4CoreParityCrossQA(unittest.TestCase):
    def _make_spliced_stream(self, side: str, sl_during_gap: bool) -> PriceStreamTensor:
        t0 = 1_700_000_000_000
        if side == "buy":
            if sl_during_gap:
                tk_t = np.array([t0 + 1_000, t0 + 2_000, t0 + 600_000], dtype=np.int64)
                tk_b = np.array([2000.5, 2000.8, 2005.0], dtype=np.float64)
                tk_a = tk_b + 0.2
                sb_t = np.array([t0 + 60_000, t0 + 120_000, t0 + 180_000], dtype=np.int64)
                sb_b = np.array([1999.0, 1985.0, 1995.0], dtype=np.float64)
                sb_a = sb_b + 0.2
            else:
                tk_t = np.array([t0 + 1_000, t0 + 2_000, t0 + 600_000], dtype=np.int64)
                tk_b = np.array([1998.0, 1985.0, 2005.0], dtype=np.float64)
                tk_a = tk_b + 0.2
                sb_t = np.array([t0 + 60_000, t0 + 120_000, t0 + 180_000], dtype=np.int64)
                sb_b = np.array([2000.0, 2001.0, 2002.0], dtype=np.float64)
                sb_a = sb_b + 0.2
        else:
            if sl_during_gap:
                tk_t = np.array([t0 + 1_000, t0 + 2_000, t0 + 600_000], dtype=np.int64)
                tk_b = np.array([1999.3, 1999.0, 1995.0], dtype=np.float64)
                tk_a = tk_b + 0.2
                sb_t = np.array([t0 + 60_000, t0 + 120_000, t0 + 180_000], dtype=np.int64)
                sb_b = np.array([2001.0, 2015.0, 2005.0], dtype=np.float64)
                sb_a = sb_b + 0.2
            else:
                tk_t = np.array([t0 + 1_000, t0 + 2_000, t0 + 600_000], dtype=np.int64)
                tk_b = np.array([2002.0, 2015.0, 1995.0], dtype=np.float64)
                tk_a = tk_b + 0.2
                sb_t = np.array([t0 + 60_000, t0 + 120_000, t0 + 180_000], dtype=np.int64)
                sb_b = np.array([1999.0, 1998.0, 1997.0], dtype=np.float64)
                sb_a = sb_b + 0.2
        return PriceStreamTensor(
            symbol="XAUUSDc",
            spread_cost=0.2,
            slippage_cost=0.05,
            tick_msc=tk_t,
            tick_bid=tk_b,
            tick_ask=tk_a,
            sub_msc=sb_t,
            sub_bid=sb_b,
            sub_ask=sb_a,
        )

    def test_spliced_stream_sl_tick_exact_and_slippage_symmetry(self) -> None:
        t0 = 1_700_000_000_000
        empty_mom_df = pd.DataFrame(columns=["datetime", "open", "high", "low", "close"])
        empty_mom_msc = np.empty(0, dtype=np.int64)
        for side, entry, sl, tp in (
            ("buy", 2000.0, 1990.0, 2030.0),
            ("sell", 2000.0, 2010.0, 1970.0),
        ):
            stream_pre = self._make_spliced_stream(side, sl_during_gap=False)
            res_pre = _sim_forward_live_parity(
                symbol="XAUUSDc",
                stream=stream_pre,
                fill_msc=t0,
                side=side,
                entry=entry,
                sl=sl,
                tp=tp,
                risk=abs(entry - sl),
                volume=Decimal("0.10"),
                momentum_df=empty_mom_df,
                momentum_close_msc=empty_mom_msc,
                opposing_walls=[],
                news_windows_msc=[],
            )
            self.assertEqual(res_pre["outcome"], "SL")
            self.assertTrue(res_pre["tick_exact"])
            self.assertLess(res_pre["r_mult"], -1.0)

            stream_gap = self._make_spliced_stream(side, sl_during_gap=True)
            res_gap = _sim_forward_live_parity(
                symbol="XAUUSDc",
                stream=stream_gap,
                fill_msc=t0,
                side=side,
                entry=entry,
                sl=sl,
                tp=tp,
                risk=abs(entry - sl),
                volume=Decimal("0.10"),
                momentum_df=empty_mom_df,
                momentum_close_msc=empty_mom_msc,
                opposing_walls=[],
                news_windows_msc=[],
            )
            self.assertEqual(res_gap["outcome"], "SL")
            self.assertFalse(res_gap["tick_exact"])
            self.assertAlmostEqual(res_gap["r_mult"], -1.0, places=6)

    def test_slice_price_stream_empty_horizon_is_not_tick_exact(self) -> None:
        t0 = 1_700_000_000_000
        tk_t = np.array([t0 + 1000], dtype=np.int64)
        tk_b = np.array([100.0], dtype=np.float64)
        tk_a = np.array([100.2], dtype=np.float64)
        empty_i = np.empty(0, dtype=np.int64)
        empty_f = np.empty(0, dtype=np.float64)
        t_arr, _, _, is_tk = slice_price_stream_after(
            tk_t, tk_b, tk_a, empty_i, empty_f, empty_f, t0, max_days=0
        )
        self.assertEqual(t_arr.size, 0)
        self.assertFalse(is_tk)
        _, _, _, mask = slice_price_stream_after_with_mask(
            tk_t, tk_b, tk_a, empty_i, empty_f, empty_f, t0, max_days=0
        )
        self.assertEqual(mask.size, 0)

    def test_three_way_entry_snap_parity_across_symbols(self) -> None:
        samples = {
            "XAUUSDc": Decimal("2345.6789"),
            "BTCUSDc": Decimal("67890.126"),
            "EURUSDc": Decimal("1.087654"),
            "USDJPYc": Decimal("154.3219"),
            "USTECc": Decimal("18901.37"),
        }
        for sym, raw_px in samples.items():
            raw_spec = CENT_SYMBOL_SPECS[sym]
            tick_sz = Decimal(str(raw_spec["trade_tick_size"]))
            digits = int(raw_spec["digits"])
            spec = SymbolSpec(
                symbol=sym,
                digits=digits,
                tick_size=tick_sz,
                volume_min=Decimal("0.01"),
                volume_max=Decimal("100"),
                volume_step=Decimal("0.01"),
                contract_size=Decimal(str(raw_spec["trade_contract_size"])),
                currency_base="USD",
                currency_profit="USD",
                currency_margin="USD",
                trade_calc_mode=0,
            )
            p_bt = _snap_dec(sym, raw_px)
            p_paper = _snap_price(raw_px, spec)
            p_auto = ((raw_px / tick_sz).quantize(Decimal("1")) * tick_sz).quantize(tick_sz)
            self.assertEqual(p_bt, p_paper, f"Backtest vs Paper mismatch on {sym}")
            self.assertEqual(p_bt, p_auto, f"Backtest vs SMCAuto mismatch on {sym}")

    def test_liquidity_context_non_finite_pools_and_last_bar_symmetry(self) -> None:
        trig_ok = pd.DataFrame(
            {
                "datetime": pd.date_range("2026-01-01", periods=5, freq="5min", tz="UTC"),
                "open": [2000.0] * 5,
                "high": [2002.0] * 5,
                "low": [1998.0] * 5,
                "close": [2000.5] * 5,
            }
        )
        trig_nan = trig_ok.copy()
        trig_nan.loc[trig_nan.index[-1], "high"] = float("nan")

        bad_pools = [
            LiquidityPool(price=float("nan"), side="sell", kind="pdh", tier="major", score=3.0),
            LiquidityPool(price=float("inf"), side="sell", kind="pwh", tier="major", score=3.0),
            LiquidityPool(price=-10.0, side="sell", kind="eqh", tier="major", score=3.0),
            LiquidityPool(price=float("nan"), side="buy", kind="pdl", tier="major", score=3.0),
            LiquidityPool(price=float("-inf"), side="buy", kind="pwl", tier="major", score=3.0),
            LiquidityPool(price=0.0, side="buy", kind="eql", tier="major", score=3.0),
        ]
        for side in ("buy", "sell"):
            res_nan = select_tiered_clear_path_dol_target(
                symbol="XAUUSDc",
                poi_kind="ob",
                side=side,
                entry=2000.0,
                risk=5.0,
                primary_rr=2.0,
                trig_df=trig_nan,
                setup_df=None,
                active_pools=bad_pools,
                cur_atr=3.0,
            )
            self.assertIsNone(res_nan.target)
            self.assertEqual(res_nan.rejected_gate, "invalid_last_bar")

            res_bad_p = select_tiered_clear_path_dol_target(
                symbol="XAUUSDc",
                poi_kind="ob",
                side=side,
                entry=2000.0,
                risk=5.0,
                primary_rr=2.0,
                trig_df=trig_ok,
                setup_df=None,
                active_pools=bad_pools,
                cur_atr=3.0,
            )
            expected_tp = Decimal("2010.00") if side == "buy" else Decimal("1990.00")
            self.assertEqual(res_bad_p.target, expected_tp)

            tp_val = Decimal("2010.0") if side == "buy" else Decimal("1990.0")
            adj_tp = adjust_tp_for_htf_barriers(
                symbol="XAUUSDc",
                side=side,
                entry=Decimal("2000.0"),
                planned_tp=tp_val,
                atr_val=3.0,
                external_pools=bad_pools,
            )
            self.assertEqual(adj_tp, tp_val)

            wall_reason = check_htf_wall_room_gate(
                symbol="XAUUSDc",
                side=side,
                entry=Decimal("2000.0"),
                risk=Decimal("5.0"),
                external_pools=bad_pools,
            )
            self.assertIsNone(wall_reason)

    def test_trade_ledger_and_sl_drift_adversarial_inputs(self) -> None:
        with self.assertRaises(ValueError):
            compute_vector_sl_drift_from_arrays(
                np.array([1_700_000_000_000, 1_700_000_060_000], dtype=np.int64),
                np.array([1.0], dtype=np.float64),
            )

        ts = np.array([1_700_000_000_000 + i * 86_400_000 for i in range(5)], dtype=np.int64)
        sl_flags = np.array([float("nan"), float("inf"), float("-inf"), 1.0, 0.0], dtype=np.float64)
        drift = compute_vector_sl_drift_from_arrays(ts, sl_flags)
        self.assertEqual(drift["n"], 5)
        self.assertEqual(drift["sl_cnt"], 1)

        df = pd.DataFrame(
            [
                {
                    "entry_utc": "2026-01-01T00:00:00Z",
                    "exit_utc": "2026-01-01T01:00:00Z",
                    "entry": float("inf"),
                    "sl": float("nan"),
                    "tp": float("-inf"),
                    "r_mult": float("inf"),
                    "flow_id": "X1",
                    "symbol": "XAUUSDc",
                    "side": "buy",
                    "outcome": "TP",
                }
            ]
        )
        ledger = CanonicalTradeLedger.from_dataframe(df)
        self.assertTrue(np.all(np.isfinite(ledger.entry)))
        self.assertTrue(np.all(np.isfinite(ledger.sl)))
        self.assertTrue(np.all(np.isfinite(ledger.tp)))
        self.assertTrue(np.all(np.isfinite(ledger.r_mult)))

    def test_portfolio_replay_handles_none_nan_inf_r_mult(self) -> None:
        trades = [
            SimpleNamespace(
                flow_id="B1",
                symbol="BTCUSDc",
                side="buy",
                entry_utc="2026-01-01T00:00:00Z",
                exit_utc="2026-01-01T01:00:00Z",
                entry=60000.0,
                sl=59500.0,
                tp=61000.0,
                risk=500.0,
                outcome="SL",
                r_mult=None,
            ),
            SimpleNamespace(
                flow_id="B1",
                symbol="BTCUSDc",
                side="sell",
                entry_utc="2026-01-01T02:00:00Z",
                exit_utc="2026-01-01T03:00:00Z",
                entry=60000.0,
                sl=60500.0,
                tp=59000.0,
                risk=500.0,
                outcome="TP",
                r_mult=float("nan"),
            ),
            SimpleNamespace(
                flow_id="B1",
                symbol="BTCUSDc",
                side="buy",
                entry_utc="2026-01-01T04:00:00Z",
                exit_utc="2026-01-01T05:00:00Z",
                entry=60000.0,
                sl=59500.0,
                tp=61000.0,
                risk=500.0,
                outcome="TP",
                r_mult=float("inf"),
            ),
        ]
        res = replay_portfolio(trades, flow_daily_stop_r=-2.0, btc_sl_cooldown_hours=1.0)
        self.assertTrue(math.isfinite(res.final_equity))
        self.assertTrue(math.isfinite(res.max_drawdown_pct))
        self.assertEqual(len(res.accepted), 3)

    def test_smc_strategy_nan_ohlc_fail_closed_buy_and_sell(self) -> None:
        df_nan = pd.DataFrame(
            {
                "datetime": pd.date_range("2026-01-01", periods=10, freq="5min", tz="UTC"),
                "open": [2000.0] * 9 + [float("nan")],
                "high": [2002.0] * 9 + [float("nan")],
                "low": [1998.0] * 9 + [float("nan")],
                "close": [2001.0] * 9 + [float("nan")],
            }
        )
        for side in ("buy", "sell"):
            code, reason = check_smart_antitrap_shield(
                symbol="XAUUSDc",
                side=side,
                flow="L1",
                frame_trigger=df_nan,
                atr_val=3.0,
            )
            self.assertIsNone(code)
            self.assertIsNone(reason)

        df_div = pd.DataFrame(
            {
                "datetime": pd.date_range("2026-01-01", periods=30, freq="1h", tz="UTC"),
                "open": [2000.0 + i for i in range(30)],
                "high": [2002.0 + i for i in range(29)] + [float("nan")],
                "low": [1998.0 + i for i in range(29)] + [float("nan")],
                "close": [2001.0 + i for i in range(30)],
            }
        )
        for bias in ("buy", "sell"):
            origin = TrendOrigin(
                bias=bias,
                origin_price=2000.0,
                origin_time=pd.Timestamp("2026-01-01T00:00:00Z"),
                origin_bar_idx=0,
                choch_bar_idx=5,
                leg_count=2,
                dist_from_origin_atr=1.5,
                origin_swept=False,
                provisional=False,
            )
            phase, _, has_div = _classify_trend_phase(df_div, bias, origin, None, 2030.0)
            self.assertIsInstance(phase, str)
            self.assertFalse(has_div)


class TestWave4ApiInfraCrossQA(unittest.TestCase):
    def test_market_data_quote_validation_and_concurrent_parquet_flush(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            settings = Settings(
                parquet_dir=str(Path(td) / "parquet"),
                ohlcv_dir=str(Path(td) / "ohlcv"),
            )
            svc = MT5MarketDataService(settings, feed=SimpleNamespace())
            for bad_bid, bad_ask in (
                (None, 2000.0),
                (2000.0, None),
                (float("nan"), 2000.0),
                (2000.0, float("inf")),
                (float("-inf"), 2000.0),
                (True, 2000.0),
                ("bad", 2000.0),
            ):
                with self.assertRaises(MarketDataError):
                    svc._quote_from_tick(
                        "XAUUSDc",
                        {"time_msc": 1_700_000_000_000, "bid": bad_bid, "ask": bad_ask},
                    )

            flushed_total: list[int] = []

            class DummyTickStore:
                def append_ticks_sync(self, rows: list[dict]) -> None:
                    flushed_total.append(len(rows))

            svc._tick_store = DummyTickStore()
            errors: list[Exception] = []

            def producer() -> None:
                try:
                    for i in range(200):
                        with svc._pending_parquet_lock:
                            svc._pending_parquet_rows.setdefault("XAUUSDc", []).append(
                                {
                                    "symbol": "XAUUSDc",
                                    "time_msc": 1_700_000_000_000 + i * 1000,
                                    "bid": 2000.0 + i * 0.01,
                                    "ask": 2000.2 + i * 0.01,
                                }
                            )
                except Exception as exc:
                    errors.append(exc)

            def flusher() -> None:
                try:
                    for _ in range(50):
                        svc._flush_pending_parquet_sync()
                except Exception as exc:
                    errors.append(exc)

            t1 = threading.Thread(target=producer)
            t2 = threading.Thread(target=flusher)
            t1.start()
            t2.start()
            t1.join()
            t2.join()
            svc._flush_pending_parquet_sync()
            self.assertEqual(errors, [])
            self.assertEqual(sum(flushed_total), 200)

    def test_paper_normalize_quote_matches_backtest_snap(self) -> None:
        svc = PaperTradingService.__new__(PaperTradingService)
        spec = SymbolSpec(
            symbol="XAUUSDc",
            digits=2,
            tick_size=Decimal("0.01"),
            volume_min=Decimal("0.01"),
            volume_max=Decimal("100"),
            volume_step=Decimal("0.01"),
            contract_size=Decimal("1"),
            currency_base="XAU",
            currency_profit="USD",
            currency_margin="USD",
            trade_calc_mode=0,
        )
        svc._specs = {"XAUUSDc": spec, "xauusdc": spec}
        raw_q = Quote(
            symbol="XAUUSDc",
            time_msc=1_700_000_000_000,
            bid=Decimal("2345.678"),
            ask=Decimal("2345.894"),
            cursor="c1",
        )
        norm_q = svc._normalize_quote_for_spec(raw_q, "XAUUSDc")
        self.assertEqual(norm_q.bid, _snap_dec("XAUUSDc", raw_q.bid))
        self.assertEqual(norm_q.ask, _snap_dec("XAUUSDc", raw_q.ask))

    def test_parquet_store_mid_price_and_missing_columns(self) -> None:
        self.assertEqual(_mid_price({"bid": float("nan"), "ask": 2000.0, "last": 1999.5}), 1999.5)
        self.assertEqual(_mid_price({"bid": float("inf"), "ask": 2000.0, "last": float("nan")}), 0.0)
        with tempfile.TemporaryDirectory() as td:
            sym_dir = Path(td) / "XAUUSDC"
            sym_dir.mkdir(parents=True)
            pd.DataFrame({"bid": [2000.0], "ask": [2000.2]}).to_parquet(
                sym_dir / "20260101.parquet", index=False
            )
            store = ParquetTickStore(td)
            df_rec = store.load_recent_sync("XAUUSDc", hours=24)
            self.assertTrue(df_rec.empty)
            df_rng = store.load_range_sync(
                "XAUUSDc",
                datetime(2026, 1, 1, tzinfo=timezone.utc),
                datetime(2026, 1, 2, tzinfo=timezone.utc),
            )
            self.assertTrue(df_rng.empty)

    def test_plan_api_safe_level_price_and_duration_cap(self) -> None:
        self.assertEqual(_safe_level_price("not_a_dict"), 0.0)
        self.assertEqual(_safe_level_price({"price": float("nan")}), 0.0)
        self.assertEqual(_safe_level_price({"price": float("inf")}), 0.0)
        self.assertEqual(_safe_level_price({"price": "2050.25"}), 2050.25)
        with self.assertRaises(HTTPException) as ctx:
            add_news_blackout(AddNewsBlackoutRequest(duration_minutes=525_601, currencies=["USD"]))
        self.assertEqual(ctx.exception.status_code, 400)

    def test_monthly_audit_payload_blocks_traversal_and_non_dict_summary(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            reports = root / "reports"
            reports.mkdir()
            (reports / "monthly_strategy_audit_latest.md").write_text("# SAFE", encoding="utf-8")
            (reports / "monthly_strategy_audit_summary.json").write_text("[1, 2, 3]", encoding="utf-8")
            (reports / "dir.md").mkdir()
            for bad in ("../secret.md", "..\\secret.md", "C:evil.md", "a\x00b.md", "dir.md"):
                res = _read_monthly_audit_payload(file=bad, root_dir=root)
                self.assertEqual(res["selected_file"], "monthly_strategy_audit_latest.md")
                self.assertEqual(res["markdown"], "# SAFE")
                self.assertEqual(res["summary"], {})

    def test_position_close_review_excursion_and_bool_score_gate(self) -> None:
        df_all_nan = pd.DataFrame(
            {
                "datetime": pd.date_range("2026-01-01T00:05:00Z", periods=3, freq="5min"),
                "_open_utc": pd.date_range("2026-01-01T00:05:00Z", periods=3, freq="5min"),
                "_close_utc": pd.date_range("2026-01-01T00:10:00Z", periods=3, freq="5min"),
                "high": [float("nan"), float("inf"), float("-inf")],
                "low": [float("nan"), float("nan"), float("nan")],
            }
        )
        opened = pd.Timestamp("2026-01-01T00:00:00Z")
        for side, entry, exit_px in (("buy", 2000.0, 2005.0), ("sell", 2000.0, 1995.0)):
            exc = _compute_post_entry_excursion(
                side=side,
                entry_price=entry,
                executable_exit_price=exit_px,
                initial_risk_points=5.0,
                opened_ts=opened,
                ltf_closed=df_all_nan,
                micro_closed=df_all_nan,
            )
            self.assertEqual(exc["bars_analyzed"], 0)
            self.assertAlmostEqual(exc["mfe_r"], 1.0, places=3)
            self.assertAlmostEqual(exc["mae_r"], 0.0, places=3)

        ok_true, reason_true = should_execute_position_close(
            {"decision": "CLOSE_NOW", "close_confidence_score": True},
            min_close_score=0,
        )
        self.assertFalse(ok_true)
        self.assertEqual(reason_true, "invalid_close_confidence_score")

    def test_trading_report_estimate_r_non_finite_and_symmetry(self) -> None:
        self.assertIsNone(_estimate_r("buy", float("nan"), 1990.0, 2010.0))
        self.assertIsNone(_estimate_r("sell", 2000.0, float("inf"), 1990.0))
        self.assertIsNone(_estimate_r("buy", 2000.0, 1990.0, float("inf")))
        self.assertIsNone(_estimate_r("buy", 2000.0, 2010.0, 2020.0))
        self.assertIsNone(_estimate_r("sell", 2000.0, 1990.0, 1980.0))
        self.assertAlmostEqual(_estimate_r("buy", 2000.0, 1990.0, 2020.0), 2.0, places=6)
        self.assertAlmostEqual(_estimate_r("sell", 2000.0, 2010.0, 1980.0), 2.0, places=6)

    def test_json_readers_ignore_non_dict_and_bad_utf8(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            p_j = Path(td) / "a.json"
            p_j.write_text("[1,2,3]", encoding="utf-8")
            self.assertEqual(read_json(p_j), {})

            p_jl = Path(td) / "b.jsonl"
            p_jl.write_bytes(b'{"ok":1}\n[1,2]\n"str"\n123\n\xff\xfe\n{"ok":2}\n')
            self.assertEqual(len(read_jsonl(p_jl)), 2)
            self.assertEqual(len(read_events(p_jl)), 2)

    def test_map_plan_archive_missing_snapshot_col_fail_closed(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            pd.DataFrame({"symbol": ["XAUUSDc"], "price": [2000.0]}).to_parquet(
                root / "key_levels.parquet", index=False
            )
            pd.DataFrame({"symbol": ["XAUUSDc"], "lower": [1990.0]}).to_parquet(
                root / "avoid_zones.parquet", index=False
            )
            kl_idx = MapPlanArchiveIndex("XAUUSDc", archive_dir=root)
            az_idx = MapPlanAvoidZoneArchiveIndex("XAUUSDc", archive_dir=root)
            self.assertIsNone(kl_idx.get_pools_at(datetime.now(timezone.utc)))
            self.assertEqual(az_idx.lookup_at(2000.0, pd.Timestamp.now(tz="UTC")), (False, None, None))


class TestWave4CliOpsCrossQA(unittest.TestCase):
    def test_file_io_concurrent_jsonl_append_and_pid_alive(self) -> None:
        self.assertTrue(_is_pid_alive(os.getpid()))
        self.assertFalse(_is_pid_alive(0))
        self.assertFalse(_is_pid_alive(-42))

        with tempfile.TemporaryDirectory() as td:
            target = Path(td) / "param_changes.jsonl"
            target.write_text('{"seed":0}', encoding="utf-8")
            errors: list[Exception] = []

            def worker(wid: int) -> None:
                try:
                    for i in range(15):
                        append_jsonl_lines_locked(
                            target,
                            [json.dumps({"worker": wid, "seq": i})],
                        )
                except Exception as exc:
                    errors.append(exc)

            threads = [threading.Thread(target=worker, args=(w,)) for w in range(4)]
            for t in threads:
                t.start()
            for t in threads:
                t.join()
            self.assertEqual(errors, [])
            lines = [ln for ln in target.read_text(encoding="utf-8").splitlines() if ln.strip()]
            self.assertEqual(len(lines), 61)
            parsed = [json.loads(ln) for ln in lines]
            self.assertEqual(parsed[0], {"seed": 0})

            out_txt = Path(td) / "atomic.txt"
            atomic_write_text(out_txt, "hello-wave4")
            self.assertEqual(out_txt.read_text(encoding="utf-8"), "hello-wave4")
            tmps = [p for p in Path(td).iterdir() if p.name.endswith(".tmp")]
            self.assertEqual(tmps, [])

    def test_boss_ops_geometry_and_diagnostics_tz_naive(self) -> None:
        now_ts = pd.Timestamp("2026-01-01T00:00:00Z")
        for setup in (
            {"side": "buy", "entry": 2000.0, "stop_loss": 2010.0, "take_profit": 2030.0},
            {"side": "buy", "entry": 2000.0, "stop_loss": 1990.0, "take_profit": 1995.0},
            {"side": "sell", "entry": 2000.0, "stop_loss": 1990.0, "take_profit": 1970.0},
            {"side": "sell", "entry": 2000.0, "stop_loss": 2010.0, "take_profit": 2005.0},
        ):
            res = _simulate_setup_forward_ohlc(
                None, symbol="XAUUSDc", as_of_ts=now_ts, setup=setup
            )
            self.assertFalse(res["simulated"])
            self.assertEqual(res["reason"], "invalid_setup_geometry")

        df_naive = pd.DataFrame(
            {
                "datetime": [pd.Timestamp("2026-01-01 00:00:00")],
                "open": [2000.0],
                "high": [2005.0],
                "low": [1995.0],
                "close": [2002.0],
            }
        )
        bars = _serialize_bars(df_naive, "1h", 5)
        self.assertEqual(len(bars), 1)
        self.assertTrue(bars[0]["open_utc"].endswith("+00:00") or bars[0]["open_utc"].endswith("Z"))

    def test_research_journal_append_without_trailing_newline(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            j_path = Path(td) / "research_journal.jsonl"
            m_path = Path(td) / "research_journal.md"
            j_path.write_text('{"id":"prev"}', encoding="utf-8")
            append_entry(
                {
                    "id": "next",
                    "logged_at_utc": "2026-01-01T00:00:00+00:00",
                    "kind": "deep_audit",
                    "title": "wave4",
                    "flows": ["X1"],
                    "verdict": "MONITOR",
                    "applied": False,
                    "review_after_utc": "2026-01-15T00:00:00+00:00",
                    "hypothesis": "test",
                    "params_tested": "none",
                    "summary": "ok",
                },
                journal_path=j_path,
                md_path=m_path,
            )
            lines = j_path.read_text(encoding="utf-8").splitlines()
            self.assertEqual(len(lines), 2)
            self.assertEqual(json.loads(lines[0])["id"], "prev")
            self.assertEqual(json.loads(lines[1])["id"], "next")

    def test_purge_stale_vector_mmap_does_not_count_failed_rmtree(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            base = Path(td)
            stale = base / "radar_vec_mmap_old"
            stale.mkdir()
            (stale / "arr.dat").write_bytes(b"0123456789")
            old_ts = 1_600_000_000.0
            os.utime(stale, (old_ts, old_ts))
            with patch("scripts.purge_old_data.shutil.rmtree", return_value=None):
                removed, mb = purge_stale_vector_mmap(mmap_root=str(base), max_age_hours=1.0, dry_run=False)
            self.assertEqual(removed, 0)
            self.assertEqual(mb, 0.0)

    def test_standalone_cli_from_neutral_cwd_imports_file_io(self) -> None:
        cli_scripts = [
            ROOT / "scripts" / "daily_flow_promotion_audit.py",
            ROOT / "scripts" / "research_journal.py",
            ROOT / "scripts" / "update_smc_params.py",
            ROOT / ".agents" / "skills" / "quant-entry-optimizer" / "scripts" / "entry_autopsy.py",
        ]
        with tempfile.TemporaryDirectory() as neutral_cwd:
            for script_path in cli_scripts:
                proc = subprocess.run(
                    [sys.executable, str(script_path), "--help"],
                    cwd=neutral_cwd,
                    capture_output=True,
                    text=True,
                    timeout=30,
                )
                self.assertEqual(
                    proc.returncode,
                    0,
                    f"{script_path.name} failed from neutral cwd: {proc.stderr}",
                )


if __name__ == "__main__":
    unittest.main()

from __future__ import annotations

from datetime import datetime, timezone
from decimal import Decimal
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

import numpy as np
import pandas as pd

from app import liquidity_context as lc
from app.configs import THIN_LIQUIDITY_RISK_MULT, TRADE_RISK_FRACTION, get_risk_profile
from app.lifecycle_contract import is_sl_not_widened
from app.sl_drift import compute_rolling_sl_drift
from app.smc_risk import (
    check_max_spread_gate,
    compute_open_portfolio_risk,
    compute_partial_close_volume,
    resolve_effective_trade_risk_fraction,
)
from scripts.backtest_live_parity import (
    SymbolPriceStream,
    _check_pit_news_blackout,
    _check_pit_thin_liquidity_active,
    _estimate_position_volume,
    _precompute_news_windows_msc,
    _to_utc_msc,
)


D = Decimal


class Wave5ShieldsAndParityTests(unittest.TestCase):
    def test_check_max_spread_gate_fails_closed_on_invalid_sl_and_bools_and_thresholds(self) -> None:
        self.assertIsNotNone(check_max_spread_gate("XAUUSDc", 3700.0, 3700.2, 0.0))
        self.assertIsNotNone(check_max_spread_gate("XAUUSDc", 3700.0, 3700.2, -5.0))
        self.assertIsNotNone(check_max_spread_gate("XAUUSDc", 3700.0, 3700.2, float("nan")))
        self.assertIsNotNone(check_max_spread_gate("XAUUSDc", 3700.0, 3700.2, float("inf")))
        self.assertIsNotNone(check_max_spread_gate("XAUUSDc", 3700.0, 3700.2, "bad"))
        self.assertIsNotNone(check_max_spread_gate("XAUUSDc", 3700.0, 3700.2, True))
        self.assertIsNotNone(check_max_spread_gate("XAUUSDc", True, 3700.2, 10.0))
        self.assertIsNotNone(check_max_spread_gate("XAUUSDc", 3700.0, False, 10.0))
        self.assertIsNotNone(
            check_max_spread_gate("XAUUSDc", 3700.0, 3700.2, 10.0, max_spread_baseline_mult=float("nan"))
        )
        self.assertIsNotNone(
            check_max_spread_gate("XAUUSDc", 3700.0, 3700.2, 10.0, max_spread_to_sl_ratio=float("inf"))
        )
        self.assertIsNone(check_max_spread_gate("XAUUSDc", 3700.0, 3700.2, None))
        self.assertIsNone(check_max_spread_gate("XAUUSDc", 3700.0, 3700.2, 10.0))

    def test_check_max_spread_gate_unknown_symbol_uses_default_profile(self) -> None:
        self.assertIsNone(check_max_spread_gate("UNKNOWNPAIRc", 1.20000, 1.20010, 0.0020))
        self.assertIsNotNone(check_max_spread_gate("UNKNOWNPAIRc", 1.20000, 1.20050, 0.0100))

    def test_resolve_effective_trade_risk_fraction_accepts_float_base(self) -> None:
        payload = {
            "schema_version": 1,
            "news_blackout_windows": [],
            "thin_liquidity_windows": [
                {
                    "title": "EUR Holiday",
                    "currencies": ["EUR"],
                    "start_utc": "2026-12-24T00:00:00+00:00",
                    "end_utc": "2026-12-24T23:59:59+00:00",
                    "enabled": True,
                },
            ],
        }
        with tempfile.TemporaryDirectory() as tmp:
            mpath = Path(tmp) / "map.json"
            mpath.write_text(json.dumps(payload), encoding="utf-8")
            lc.reset_liquidity_map_cache()
            rf, note = resolve_effective_trade_risk_fraction(
                "EURUSDc",
                "2026-12-24T00:00:00+00:00",
                base_risk_fraction=0.02,
                map_path=mpath,
            )
            self.assertEqual(rf, D("0.02") * THIN_LIQUIDITY_RISK_MULT)
            self.assertIsNotNone(note)
            rf_end, note_end = resolve_effective_trade_risk_fraction(
                "EURUSDc",
                "2026-12-24T23:59:59+00:00",
                base_risk_fraction=0.02,
                map_path=mpath,
            )
            self.assertEqual(rf_end, D("0.02") * THIN_LIQUIDITY_RISK_MULT)
            self.assertIsNotNone(note_end)
            rf_out, note_out = resolve_effective_trade_risk_fraction(
                "EURUSDc",
                "2026-12-25T00:00:00+00:00",
                base_risk_fraction=0.02,
                map_path=mpath,
            )
            self.assertEqual(rf_out, D("0.02"))
            self.assertIsNone(note_out)

    def test_compute_partial_close_volume_rejects_non_finite_and_invalid_fraction(self) -> None:
        p, r = compute_partial_close_volume(D("NaN"), D("0.01"), D("0.01"))
        self.assertEqual(p, D("0"))
        self.assertTrue(r.is_nan())
        p2, r2 = compute_partial_close_volume(D("0.10"), D("0.01"), D("0.01"), close_fraction=D("1.0"))
        self.assertEqual((p2, r2), (D("0"), D("0.10")))
        p3, r3 = compute_partial_close_volume(D("0.10"), D("0.01"), D("0.01"), close_fraction=D("0"))
        self.assertEqual((p3, r3), (D("0"), D("0.10")))

    def test_compute_open_portfolio_risk_skips_invalid_side_and_supports_dict_spec(self) -> None:
        positions = [
            {
                "symbol": "XAUUSDc",
                "side": "invalid_side",
                "volume": "0.10",
                "entry_price": "3700.0",
                "stop_loss": "3690.0",
            },
            {
                "symbol": "XAUUSDc",
                "side": "buy",
                "volume": "0.10",
                "entry_price": "3700.0",
                "stop_loss": "3690.0",
            },
        ]
        res = compute_open_portfolio_risk(
            positions,
            spec_resolver=lambda _s: {"trade_contract_size": D("2.0"), "currency_profit": "EUC"},
        )
        self.assertEqual(res["at_risk_positions_count"], 1)
        self.assertEqual(res["at_risk_usd"], 2.0)

    def test_is_sl_not_widened_rejects_bool_and_handles_enum_like_side(self) -> None:
        class _SideObj:
            value = "buy"

        self.assertFalse(is_sl_not_widened("buy", False, True))
        self.assertFalse(is_sl_not_widened("sell", True, False))
        self.assertTrue(is_sl_not_widened(_SideObj(), D("100"), D("105")))
        self.assertFalse(is_sl_not_widened(_SideObj(), D("100"), D("95")))

    def test_sl_drift_does_not_misresolve_out_prefix_as_time_key(self) -> None:
        rows = [{"out_15": 1700000000, "outcome": "SL"} for _ in range(10)]
        res = compute_rolling_sl_drift(rows)
        self.assertEqual(res["n"], 0)
        self.assertEqual(res["drift_status"], "INSUFFICIENT_SAMPLE")

    def test_backtest_utc_msc_handles_naive_datetime_and_nat(self) -> None:
        dt_naive = datetime(2026, 12, 31, 10, 0, 0)
        dt_aware = datetime(2026, 12, 31, 10, 0, 0, tzinfo=timezone.utc)
        ts_naive = pd.Timestamp("2026-12-31 10:00:00")
        ts_aware = pd.Timestamp("2026-12-31 10:00:00+00:00")
        expected = int(dt_aware.timestamp() * 1000)
        self.assertEqual(_to_utc_msc(dt_naive), expected)
        self.assertEqual(_to_utc_msc(dt_aware), expected)
        self.assertEqual(_to_utc_msc(ts_naive), expected)
        self.assertEqual(_to_utc_msc(ts_aware), expected)
        self.assertIsNone(_to_utc_msc(pd.NaT))
        self.assertIsNone(_to_utc_msc(None))

    def test_backtest_stream_spread_and_resolve_entry_naive_datetime_and_invalid_sl(self) -> None:
        stream = SymbolPriceStream.__new__(SymbolPriceStream)
        stream.symbol = "EURUSDc"
        stream.rp = get_risk_profile("EURUSDc")
        t0 = datetime(2026, 12, 31, 10, 0, 0, tzinfo=timezone.utc)
        t0_naive = datetime(2026, 12, 31, 10, 0, 0)
        stream.tick_msc = np.array([int(t0.timestamp() * 1000)], dtype=np.int64)
        stream.tick_bid = np.array([1.10000], dtype=np.float64)
        stream.tick_ask = np.array([1.10120], dtype=np.float64)

        self.assertTrue(stream.is_entry_spread_blocked(t0_naive, 0.0010))
        self.assertTrue(stream.is_entry_spread_blocked(t0, float("nan")))
        self.assertTrue(stream.is_entry_spread_blocked(t0, None))
        self.assertTrue(stream.is_entry_spread_blocked(pd.NaT, 0.0010))

        buy_px, buy_msc, buy_tick = stream.resolve_entry("buy", t0_naive, 1.10000)
        sell_px, sell_msc, sell_tick = stream.resolve_entry("sell", t0_naive, 1.10000)
        self.assertTrue(buy_tick)
        self.assertTrue(sell_tick)
        self.assertEqual(buy_msc, int(t0.timestamp() * 1000))
        self.assertEqual(sell_msc, int(t0.timestamp() * 1000))
        self.assertAlmostEqual(buy_px, 1.10120, places=5)
        self.assertAlmostEqual(sell_px, 1.10000, places=5)

    def test_backtest_pit_news_and_thin_liquidity_edge_cases(self) -> None:
        t_start = datetime(2026, 12, 31, 12, 0, 0, tzinfo=timezone.utc)
        t_end = datetime(2026, 12, 31, 13, 0, 0, tzinfo=timezone.utc)
        wins = [(int(t_start.timestamp() * 1000), int(t_end.timestamp() * 1000), "Holiday")]
        self.assertTrue(_check_pit_news_blackout("XAUUSDc", datetime(2026, 12, 31, 12, 0, 0), wins))
        self.assertTrue(_check_pit_news_blackout("XAUUSDc", datetime(2026, 12, 31, 13, 0, 0), wins))
        self.assertFalse(_check_pit_news_blackout("XAUUSDc", datetime(2026, 12, 31, 13, 0, 1), wins))
        self.assertFalse(_check_pit_news_blackout("XAUUSDc", pd.NaT, wins))

        with patch.object(lc, "load_liquidity_map", return_value={"news_blackout_windows": None}):
            self.assertEqual(_precompute_news_windows_msc("XAUUSDc"), [])

        self.assertFalse(_check_pit_thin_liquidity_active("EURUSDc", pd.NaT))
        with patch.object(lc, "check_thin_liquidity_active", return_value="Thin holiday"):
            self.assertTrue(_check_pit_thin_liquidity_active("EURUSDc", pd.Timestamp("2026-12-24T12:00:00+00:00")))
            vol_thin = _estimate_position_volume(
                "XAUUSDc",
                "buy",
                3700.0,
                3690.0,
                live_cent_mode=False,
                equity_raw=1000.0,
                at_utc=pd.Timestamp("2026-12-24T12:00:00+00:00"),
            )
            vol_sell_thin = _estimate_position_volume(
                "XAUUSDc",
                "sell",
                3700.0,
                3710.0,
                live_cent_mode=False,
                equity_raw=1000.0,
                at_utc=pd.Timestamp("2026-12-24T12:00:00+00:00"),
            )
            self.assertEqual(vol_thin, vol_sell_thin)
        with patch.object(lc, "check_thin_liquidity_active", return_value=None):
            vol_norm = _estimate_position_volume(
                "XAUUSDc",
                "buy",
                3700.0,
                3690.0,
                live_cent_mode=False,
                equity_raw=1000.0,
                at_utc=pd.Timestamp("2026-12-24T12:00:00+00:00"),
            )
            self.assertEqual(vol_thin, vol_norm * THIN_LIQUIDITY_RISK_MULT)
            self.assertEqual(TRADE_RISK_FRACTION * THIN_LIQUIDITY_RISK_MULT, D("0.010"))


if __name__ == "__main__":
    unittest.main()

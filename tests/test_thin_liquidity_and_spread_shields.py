from __future__ import annotations

from datetime import datetime, timezone
from decimal import Decimal
import json
from pathlib import Path
import tempfile
import unittest

import numpy as np
import pandas as pd

from app import liquidity_context as lc
from app.configs import (
    MAX_SPREAD_BASELINE_MULT,
    MAX_SPREAD_TO_SL_RATIO,
    THIN_LIQUIDITY_RISK_MULT,
    TRADE_RISK_FRACTION,
)
from app.econ_calendar import transform_raw_calendar_events
from app.smc_risk import (
    check_max_spread_gate,
    get_risk_controls_manifest,
    resolve_effective_trade_risk_fraction,
)
from scripts.backtest_live_parity import SymbolPriceStream


D = Decimal


class ThinLiquidityAndSpreadShieldTests(unittest.TestCase):
    def test_single_bank_holiday_stays_yellow_thin_liquidity(self) -> None:
        now = datetime(2026, 12, 27, 10, 0, tzinfo=timezone.utc)
        raw = [
            {
                "title": "Bank Holiday",
                "country": "GBP",
                "date": "2026-12-28T00:00:00+00:00",
                "impact": "Holiday",
            },
        ]
        res = transform_raw_calendar_events(raw, now_utc=now)
        self.assertEqual(len(res["news_blackout_windows"]), 0)
        self.assertEqual(len(res["thin_liquidity_windows"]), 1)
        win = res["thin_liquidity_windows"][0]
        self.assertEqual(win["currencies"], ["GBP"])
        self.assertEqual(win["min_pool_score"], 3.5)
        self.assertEqual(win["holiday_tier"], "yellow")

    def test_multi_bank_holiday_promotes_to_red_blackout_excluding_btc(self) -> None:
        now = datetime(2026, 12, 30, 10, 0, tzinfo=timezone.utc)
        raw = [
            {
                "title": "Bank Holiday",
                "country": "JPY",
                "date": "2026-12-31T00:00:00+00:00",
                "impact": "Holiday",
            },
            {
                "title": "German Bank Holiday",
                "country": "EUR",
                "date": "2026-12-31T00:00:00+00:00",
                "impact": "Holiday",
            },
            {
                "title": "Bank Holiday",
                "country": "USD",
                "date": "2027-01-01T00:00:00+00:00",
                "impact": "Holiday",
            },
            {
                "title": "Bank Holiday",
                "country": "GBP",
                "date": "2027-01-01T00:00:00+00:00",
                "impact": "Holiday",
            },
        ]
        res = transform_raw_calendar_events(raw, now_utc=now)
        self.assertEqual(len(res["news_blackout_windows"]), 2)
        self.assertEqual(len(res["thin_liquidity_windows"]), 0)
        w31 = res["news_blackout_windows"][0]
        self.assertEqual(w31["holiday_tier"], "red")
        self.assertEqual(w31["currencies"], ["EUR", "GBP", "JPY", "USD", "XAU"])

        with tempfile.TemporaryDirectory() as tmp:
            mpath = Path(tmp) / "map.json"
            mpath.write_text(json.dumps(res), encoding="utf-8")
            lc.reset_liquidity_map_cache()
            t_check = "2026-12-31T12:00:00+00:00"
            for sym in ("XAUUSDc", "EURUSDc", "GBPUSDc", "USDJPYc", "USOILc", "USTECc"):
                self.assertIsNotNone(lc.check_news_blackout(sym, t_check, map_path=mpath), sym)
            self.assertIsNone(lc.check_news_blackout("BTCUSDc", t_check, map_path=mpath))

            sh_ok, sh_sl, sh_ev = lc.check_pre_news_shield(
                "XAUUSDc",
                "buy",
                D("3700.0"),
                D("3690.0"),
                D("3705.0"),
                D("10.0"),
                D("0.6"),
                at_time=t_check,
                map_path=mpath,
            )
            self.assertTrue(sh_ok)
            self.assertEqual(sh_sl, D("3700.6"))
            self.assertIsNotNone(sh_ev)

    def test_max_spread_gate_allows_normal_and_blocks_spikes_and_invalid_quotes(self) -> None:
        self.assertIsNone(check_max_spread_gate("XAUUSDc", 3700.00, 3700.24, 10.0))
        self.assertIsNone(check_max_spread_gate("BTCUSDc", 50000.0, 50018.0, 400.0))
        self.assertIsNone(check_max_spread_gate("EURUSDc", 1.10000, 1.10010, 0.0010))
        self.assertIsNone(check_max_spread_gate("USDJPYc", 155.000, 155.010, 0.10))

        self.assertIsNotNone(check_max_spread_gate("EURUSDc", 1.10000, 1.10120, 0.0100))
        self.assertIsNotNone(check_max_spread_gate("XAUUSDc", 3700.00, 3701.20, 20.0))
        self.assertIsNotNone(check_max_spread_gate("BTCUSDc", 50000.0, 50040.0, 1000.0))

        self.assertIsNotNone(check_max_spread_gate("XAUUSDc", 3700.00, 3700.80, 4.0))

        self.assertIsNotNone(check_max_spread_gate("XAUUSDc", 3700.50, 3700.20, 10.0))
        self.assertIsNotNone(check_max_spread_gate("XAUUSDc", float("nan"), 3700.20, 10.0))
        self.assertIsNotNone(check_max_spread_gate("XAUUSDc", 0.0, 3700.20, 10.0))

    def test_backtest_stream_spread_gate_matches_runtime_parity(self) -> None:
        stream = SymbolPriceStream.__new__(SymbolPriceStream)
        stream.symbol = "EURUSDc"
        t0 = pd.Timestamp("2026-12-31T10:00:00+00:00")
        t1 = pd.Timestamp("2026-12-31T10:05:00+00:00")
        stream.tick_msc = np.array([int(t0.timestamp() * 1000), int(t1.timestamp() * 1000)], dtype=np.int64)
        stream.tick_bid = np.array([1.10000, 1.10000], dtype=np.float64)
        stream.tick_ask = np.array([1.10010, 1.10120], dtype=np.float64)
        self.assertFalse(stream.is_entry_spread_blocked(t0, 0.0010))
        self.assertTrue(stream.is_entry_spread_blocked(t1, 0.0010))

    def test_thin_liquidity_risk_scaling_and_manifest(self) -> None:
        payload = {
            "schema_version": 1,
            "news_blackout_windows": [],
            "thin_liquidity_windows": [
                {
                    "title": "EUR Holiday: German Bank Holiday",
                    "currencies": ["EUR"],
                    "start_utc": "2026-12-24T00:00:00+00:00",
                    "end_utc": "2026-12-24T23:59:59+00:00",
                    "min_pool_score": 3.5,
                    "enabled": True,
                },
                {
                    "title": "Disabled Holiday",
                    "currencies": ["GBP"],
                    "start_utc": "2026-12-24T00:00:00+00:00",
                    "end_utc": "2026-12-24T23:59:59+00:00",
                    "enabled": False,
                },
            ],
        }
        with tempfile.TemporaryDirectory() as tmp:
            mpath = Path(tmp) / "map.json"
            mpath.write_text(json.dumps(payload), encoding="utf-8")
            lc.reset_liquidity_map_cache()
            t_in = "2026-12-24T12:00:00+00:00"
            t_out = "2026-12-25T12:00:00+00:00"

            rf_eur, note_eur = resolve_effective_trade_risk_fraction("EURUSDc", t_in, map_path=mpath)
            self.assertEqual(rf_eur, TRADE_RISK_FRACTION * THIN_LIQUIDITY_RISK_MULT)
            self.assertIsNotNone(note_eur)

            rf_xau, note_xau = resolve_effective_trade_risk_fraction("XAUUSDc", t_in, map_path=mpath)
            self.assertEqual(rf_xau, TRADE_RISK_FRACTION)
            self.assertIsNone(note_xau)

            rf_gbp, note_gbp = resolve_effective_trade_risk_fraction("GBPUSDc", t_in, map_path=mpath)
            self.assertEqual(rf_gbp, TRADE_RISK_FRACTION)
            self.assertIsNone(note_gbp)

            rf_after, note_after = resolve_effective_trade_risk_fraction("EURUSDc", t_out, map_path=mpath)
            self.assertEqual(rf_after, TRADE_RISK_FRACTION)
            self.assertIsNone(note_after)

        manifest = get_risk_controls_manifest()
        self.assertEqual(manifest["max_spread_gate"]["status"], "active")
        self.assertEqual(manifest["max_spread_gate"]["max_spread_to_sl_ratio"], float(MAX_SPREAD_TO_SL_RATIO))
        self.assertEqual(manifest["max_spread_gate"]["max_spread_baseline_mult"], float(MAX_SPREAD_BASELINE_MULT))
        self.assertEqual(manifest["thin_liquidity_risk_scale"]["risk_mult"], float(THIN_LIQUIDITY_RISK_MULT))


if __name__ == "__main__":
    unittest.main()

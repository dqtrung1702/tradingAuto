from __future__ import annotations

import json
from pathlib import Path
import sys
import tempfile
import unittest

import pandas as pd

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from app import liquidity_context as lc  # noqa: E402
from scripts.build_daily_liquidity_map import extract_symbol_map  # noqa: E402


class LiquidityContextAndMapTests(unittest.TestCase):
    def setUp(self) -> None:
        lc.reset_liquidity_map_cache()
        self.tmp = tempfile.TemporaryDirectory()
        self.map_path = Path(self.tmp.name) / "daily_liquidity_map.json"
        payload = {
            "schema_version": 1,
            "generated_at": "2026-11-26T06:30:00+00:00",
            "news_blackout_windows": [
                {
                    "title": "US Core PCE",
                    "currencies": ["USD"],
                    "start_utc": "2026-11-26T13:10:00+00:00",
                    "end_utc": "2026-11-26T13:55:00+00:00",
                },
                {
                    "title": "BoJ Rate Statement",
                    "currencies": ["JPY"],
                    "start_utc": "2026-11-27T03:00:00+00:00",
                    "end_utc": "2026-11-27T04:00:00+00:00",
                },
            ],
            "thin_liquidity_windows": [
                {
                    "title": "US Thanksgiving Holiday",
                    "currencies": ["USD", "XAU"],
                    "start_utc": "2026-11-26T18:00:00+00:00",
                    "end_utc": "2026-11-26T23:00:00+00:00",
                    "min_pool_score": 3.5,
                }
            ],
            "symbols": {
                "XAUUSDc": {
                    "key_levels": [
                        {"kind": "pmh", "side": "sell", "price": 3680.5, "source_tf": "1M", "base_score": 3.4, "label": "PMH (3680.5)"},
                        {"kind": "pwl", "side": "buy", "price": 3425.0, "source_tf": "1w", "base_score": 3.2, "label": "PWL (3425)"},
                    ],
                    "avoid_zones": [
                        {"lower": 3548.0, "upper": 3565.0, "min_pool_score": 3.5, "reason": "4H Choppy Equilibrium"}
                    ],
                }
            },
        }
        self.map_path.write_text(json.dumps(payload), encoding="utf-8")

    def tearDown(self) -> None:
        lc.reset_liquidity_map_cache()
        self.tmp.cleanup()

    def test_currency_specific_news_blackout(self) -> None:
        # 13:30 UTC: US Core PCE chặn XAUUSDc, BTCUSDc, EURUSDc nhưng KHÔNG chặn EURJPYc!
        self.assertIsNotNone(lc.check_news_blackout("XAUUSDc", "2026-11-26T13:30:00+00:00", map_path=self.map_path))
        self.assertIsNotNone(lc.check_news_blackout("BTCUSDc", "2026-11-26T13:30:00+00:00", map_path=self.map_path))
        self.assertIsNone(lc.check_news_blackout("EURJPYc", "2026-11-26T13:30:00+00:00", map_path=self.map_path))

        # 03:30 UTC ngày 27/11: BoJ chặn USDJPYc & EURJPYc nhưng KHÔNG chặn EURUSDc
        self.assertIsNotNone(lc.check_news_blackout("EURJPYc", "2026-11-27T03:30:00+00:00", map_path=self.map_path))
        self.assertIsNone(lc.check_news_blackout("EURUSDc", "2026-11-27T03:30:00+00:00", map_path=self.map_path))

    def test_effective_min_pool_score_raises_in_holiday_or_avoid_zone(self) -> None:
        # Giờ thường + ngoài vùng avoid -> giữ chuẩn 2.5
        sc_norm, note_norm = lc.get_effective_min_pool_score(
            "XAUUSDc", 3590.0, "2026-11-26T10:00:00+00:00", base_score=2.5, map_path=self.map_path
        )
        self.assertEqual(sc_norm, 2.5)
        self.assertIsNone(note_norm)

        # Nằm trong avoid_zone [3548, 3565] -> nâng lên 3.5
        sc_az, note_az = lc.get_effective_min_pool_score(
            "XAUUSDc", 3555.0, "2026-11-26T10:00:00+00:00", base_score=2.5, map_path=self.map_path
        )
        self.assertEqual(sc_az, 3.5)
        self.assertIn("avoid_zone", note_az or "")

        # Rơi vào phiên nghỉ lễ Thanksgiving (19:00 UTC) -> nâng lên 3.5 cho XAU nhưng giữ 2.5 cho EURJPY
        sc_hol, _ = lc.get_effective_min_pool_score(
            "XAUUSDc", 3590.0, "2026-11-26T19:00:00+00:00", base_score=2.5, map_path=self.map_path
        )
        sc_ej, _ = lc.get_effective_min_pool_score(
            "EURJPYc", 174.5, "2026-11-26T19:00:00+00:00", base_score=2.5, map_path=self.map_path
        )
        self.assertEqual(sc_hol, 3.5)
        self.assertEqual(sc_ej, 2.5)

    def test_external_pools_loaded_and_extractor_computes_deterministic_levels(self) -> None:
        pools = lc.get_external_liquidity_pools("XAUUSDc", map_path=self.map_path)
        self.assertEqual(len(pools), 2)
        self.assertEqual({p.kind for p in pools}, {"pmh", "pwl"})

        # Kiểm tra hàm toán học extract_symbol_map
        df_1m = pd.DataFrame({
            "datetime": pd.date_range("2026-10-01", periods=2, freq="30D", tz="UTC"),
            "open": [3500.0, 3550.0], "high": [3700.0, 3620.0], "low": [3400.0, 3480.0], "close": [3550.0, 3580.0],
        })
        df_1w = pd.DataFrame({
            "datetime": pd.date_range("2026-11-09", periods=3, freq="7D", tz="UTC"),
            "open": [3500.0, 3520.0, 3560.0], "high": [3650.0, 3640.0, 3600.0],
            "low": [3450.0, 3430.0, 3510.0], "close": [3520.0, 3560.0, 3580.0],
        })
        df_1d = pd.DataFrame({
            "datetime": pd.date_range("2026-11-01", periods=25, freq="1D", tz="UTC"),
            "open": [3550.0] * 25, "high": [3595.0] * 25, "low": [3520.0] * 25, "close": [3575.0] * 25,
        })
        df_4h = pd.DataFrame({
            "datetime": pd.date_range("2026-11-20", periods=35, freq="4h", tz="UTC"),
            "open": [3560.0] * 35, "high": [3610.0] * 35, "low": [3510.0] * 35, "close": [3575.0] * 35,
        })
        res = extract_symbol_map("XAUUSDc", {"1M": df_1m, "1w": df_1w, "1d": df_1d, "4h": df_4h, "1h": df_4h})
        kinds = {kl["kind"] for kl in res["key_levels"]}
        self.assertIn("pmh", kinds)
        self.assertIn("pml", kinds)
        self.assertIn("pwh", kinds)
        self.assertIn("pwl", kinds)
        self.assertIn("pdh", kinds)
        self.assertIn("pdl", kinds)


if __name__ == "__main__":
    unittest.main()

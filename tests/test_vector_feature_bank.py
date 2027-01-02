from __future__ import annotations

import unittest

import numpy as np
import pandas as pd

from app.indicators import adx, atr, ema, wilder_rsi
from app.smc_strategy import confirmed_swings
from app.vector_core import (
    VectorFeatureBank,
    compute_candle_microstructure,
    compute_causal_swings,
    compute_pit_news_mask,
    compute_session_masks,
    dataframe_to_ohlcv_tensor,
    extract_intraday_tick_gaps,
    vector_adx,
    vector_atr,
    vector_ema,
    vector_wilder_rsi,
)


class TestVectorFeatureBank(unittest.TestCase):
    def _sample_df(self, n: int = 80) -> pd.DataFrame:
        rng = np.random.default_rng(42)
        base = 2000.0 + np.cumsum(rng.normal(0.0, 2.0, size=n))
        spread = rng.uniform(0.5, 4.0, size=n)
        o = base
        c = base + rng.normal(0.0, 1.8, size=n)
        h = np.maximum(o, c) + spread
        l = np.minimum(o, c) - spread * 0.9
        dt = pd.date_range("2026-12-01T00:00:00Z", periods=n, freq="5min")
        return pd.DataFrame(
            {
                "datetime": dt,
                "open": o,
                "high": h,
                "low": l,
                "close": c,
                "volume": rng.uniform(10, 100, size=n),
            }
        )

    def test_indicators_match_scalar_within_1e12(self) -> None:
        df = self._sample_df(90)
        np.testing.assert_allclose(
            vector_atr(df["high"], df["low"], df["close"], 14),
            atr(df, 14).to_numpy(dtype=float),
            atol=1e-12,
            rtol=1e-12,
            equal_nan=True,
        )
        np.testing.assert_allclose(
            vector_ema(df["close"], 21),
            ema(df["close"], 21).to_numpy(dtype=float),
            atol=1e-12,
            rtol=1e-12,
            equal_nan=True,
        )
        np.testing.assert_allclose(
            vector_wilder_rsi(df["close"], 14),
            wilder_rsi(df["close"], 14).to_numpy(dtype=float),
            atol=1e-12,
            rtol=1e-12,
            equal_nan=True,
        )
        np.testing.assert_allclose(
            vector_adx(df["high"], df["low"], df["close"], 14),
            adx(df, 14).to_numpy(dtype=float),
            atol=1e-12,
            rtol=1e-12,
            equal_nan=True,
        )

    def test_causal_swings_match_smc_strategy_and_no_lookahead(self) -> None:
        df = self._sample_df(75)
        swings_ref = confirmed_swings(df, left=2, right=2)
        ref_hi = [(s.index, s.price) for s in swings_ref if s.kind == "high"]
        ref_lo = [(s.index, s.price) for s in swings_ref if s.kind == "low"]

        cs = compute_causal_swings(df["high"], df["low"], left=2, right=2)
        self.assertEqual(list(zip(cs.high_indices.tolist(), cs.high_prices.tolist())), ref_hi)
        self.assertEqual(list(zip(cs.low_indices.tolist(), cs.low_prices.tolist())), ref_lo)
        if cs.high_indices.size > 0:
            first_hi = int(cs.high_indices[0])
            hi_before, _ = cs.confirmed_highs_up_to(first_hi + 1)
            hi_at, _ = cs.confirmed_highs_up_to(first_hi + 2)
            self.assertNotIn(first_hi, hi_before.tolist())
            self.assertIn(first_hi, hi_at.tolist())

    def test_microstructure_buy_sell_symmetry(self) -> None:
        o = np.array([10.0, 12.0, 10.0])
        h = np.array([13.0, 13.0, 10.0])
        l = np.array([9.0, 9.0, 10.0])
        c = np.array([12.0, 10.0, 10.0])
        a = np.array([2.0, 2.0, 0.0])
        m = compute_candle_microstructure(o, h, l, c, a)
        self.assertAlmostEqual(float(m.body[0]), float(m.body[1]))
        self.assertAlmostEqual(float(m.upper_wick[0]), float(m.upper_wick[1]))
        self.assertAlmostEqual(float(m.lower_wick[0]), float(m.lower_wick[1]))
        self.assertAlmostEqual(float(m.body_atr_ratio[2]), 0.0)
        self.assertAlmostEqual(float(m.upper_wick_body_ratio[2]), 0.0)

    def test_session_masks_pit_news_and_tick_gaps(self) -> None:
        ts = np.array(
            [
                int(pd.Timestamp("2026-12-01T00:15:00Z").timestamp() * 1000),
                int(pd.Timestamp("2026-12-01T03:00:00Z").timestamp() * 1000),
                int(pd.Timestamp("2026-12-01T09:00:00Z").timestamp() * 1000),
                int(pd.Timestamp("2026-12-01T15:00:00Z").timestamp() * 1000),
                int(pd.Timestamp("2026-12-01T22:00:00Z").timestamp() * 1000),
            ],
            dtype=np.int64,
        )
        sm = compute_session_masks(ts)
        self.assertEqual(sm.rollover_mask.tolist(), [True, False, False, False, True])
        self.assertEqual(sm.session_code.tolist(), [0, 1, 2, 3, 0])

        t_win_st = ts[1]
        t_win_en = ts[3]
        news_wins = [(t_win_st, t_win_en, "CPI", ts[2], ts[3])]
        nm = compute_pit_news_mask(ts, news_wins)
        self.assertEqual(nm.tolist(), [False, False, True, False, False])

        tk = np.array([1000, 2000, 180_000, 181_000, 30_000_000], dtype=np.int64)
        gaps_fx = extract_intraday_tick_gaps(tk, threshold_sec=120.0, is_24_7=False)
        gaps_24 = extract_intraday_tick_gaps(tk, threshold_sec=120.0, is_24_7=True)
        self.assertEqual(gaps_fx.shape, (1, 3))
        self.assertEqual(gaps_24.shape, (2, 3))

    def test_feature_bank_from_tensor(self) -> None:
        tensor = dataframe_to_ohlcv_tensor("BTCUSDc", "15min", self._sample_df(40))
        bank = VectorFeatureBank.from_tensor(tensor)
        self.assertEqual(bank.atr14.size, 40)
        self.assertEqual(bank.ema21.size, 40)
        self.assertEqual(bank.wilder_rsi14.size, 40)
        self.assertEqual(bank.adx14.size, 40)
        self.assertFalse(bank.atr14.flags.writeable)


if __name__ == "__main__":
    unittest.main()

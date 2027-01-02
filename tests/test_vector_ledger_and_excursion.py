from __future__ import annotations

import unittest

import numpy as np
import pandas as pd

from app.sl_drift import compute_rolling_sl_drift
from app.vector_core import (
    CanonicalTradeLedger,
    DailyCumulativeRLedger,
    IntervalIndex,
    PriceStreamTensor,
    batch_compute_trade_excursions,
    compute_vector_metrics,
    compute_vector_sl_drift_from_arrays,
    first_true_offset,
    windowed_first_true_offset,
)
from tools.radartrading_ops.diagnostics import _compute_trade_excursion


class TestVectorLedgerAndExcursion(unittest.TestCase):
    def test_first_true_and_windowed_offset(self) -> None:
        mask = np.array([False, False, True, True], dtype=bool)
        self.assertEqual(first_true_offset(mask), 2)
        self.assertIsNone(first_true_offset(np.zeros(4, dtype=bool)))
        ts = np.array([100, 200, 300, 400, 500], dtype=np.int64)
        vals = np.array([1.0, 2.0, 5.0, 6.0, 1.0], dtype=np.float64)
        off_buy = windowed_first_true_offset(ts, vals, 150, 450, is_buy=True, trig_px=4.5, floor_px=2.0)
        self.assertEqual(off_buy, 2)
        off_sell = windowed_first_true_offset(ts, vals, 150, 500, is_buy=False, trig_px=1.5, floor_px=2.0)
        self.assertEqual(off_sell, 4)

    def test_batch_excursions_match_scalar_diagnostics(self) -> None:
        t0 = int(pd.Timestamp("2026-12-01T00:00:00Z").timestamp() * 1000)
        tk_msc = np.array([t0 + i * 60_000 for i in range(10)], dtype=np.int64)
        bid = np.array([100.0, 100.3, 98.9, 98.6, 101.2, 101.5, 99.0, 97.0, 97.5, 102.0], dtype=np.float64)
        ask = bid + 0.1
        empty_i = np.empty(0, dtype=np.int64)
        empty_f = np.empty(0, dtype=np.float64)
        stream = PriceStreamTensor(
            symbol="XAUUSDC",
            spread_cost=0.1,
            slippage_cost=0.0,
            tick_msc=tk_msc,
            tick_bid=bid,
            tick_ask=ask,
            sub_msc=empty_i,
            sub_bid=empty_f,
            sub_ask=empty_f,
        )
        trades = [
            {
                "side": "buy",
                "entry": 100.0,
                "sl": 99.0,
                "tp": 101.6,
                "risk": 1.0,
                "r_mult": -1.0,
                "outcome": "SL",
                "lifecycle_note": "direct_sl",
                "entry_utc": pd.Timestamp(t0, unit="ms", tz="UTC"),
                "exit_utc": pd.Timestamp(t0 + 120_000, unit="ms", tz="UTC"),
            },
            {
                "side": "sell",
                "entry": 100.0,
                "sl": 101.0,
                "tp": 98.4,
                "risk": 1.0,
                "r_mult": -1.0,
                "outcome": "SL",
                "lifecycle_note": "direct_sl",
                "entry_utc": pd.Timestamp(t0, unit="ms", tz="UTC"),
                "exit_utc": pd.Timestamp(t0 + 240_000, unit="ms", tz="UTC"),
            },
        ]
        batch = batch_compute_trade_excursions(
            entries_msc=[int(t["entry_utc"].timestamp() * 1000) for t in trades],
            exits_msc=[int(t["exit_utc"].timestamp() * 1000) for t in trades],
            sides_is_buy=[t["side"] == "buy" for t in trades],
            entries=[t["entry"] for t in trades],
            sls=[t["sl"] for t in trades],
            tps=[t["tp"] for t in trades],
            risks=[t["risk"] for t in trades],
            r_mults=[t["r_mult"] for t in trades],
            outcomes=[t["outcome"] for t in trades],
            lifecycle_notes=[t["lifecycle_note"] for t in trades],
            stream=stream,
        )
        for i, row in enumerate(trades):
            ref = _compute_trade_excursion(row, stream)
            self.assertAlmostEqual(float(batch["mfe_r"][i]), float(ref["mfe_r"]), places=6)
            self.assertAlmostEqual(float(batch["mae_r"][i]), float(ref["mae_r"]), places=6)
            self.assertEqual(bool(batch["post_sl_1r_12h"][i]), bool(ref["post_sl_1r_12h"]))
            self.assertAlmostEqual(float(batch["post_sl_extra_mae_r"][i]), float(ref["post_sl_extra_mae_r"]), places=6)
            self.assertEqual(str(batch["sl_pathology"][i]), str(ref["sl_pathology"]))

    def test_vector_sl_drift_exact_parity(self) -> None:
        outcomes = ["TP", "TP", "SL", "TP", "SL", "SL", "SL", "SL", "SL", "SL", "SL", "SL"]
        base_dt = pd.Timestamp("2026-12-01T08:00:00Z")
        records = [
            {"entry_utc": (base_dt + pd.Timedelta(days=i)).isoformat(), "outcome": oc}
            for i, oc in enumerate(outcomes)
        ]
        ref = compute_rolling_sl_drift(records, time_key="entry_utc", outcome_key="outcome", include_daily_series=True)
        ts_arr = np.array([int(pd.Timestamp(r["entry_utc"]).timestamp() * 1000) for r in records], dtype=np.int64)
        sl_arr = np.array([1 if r["outcome"] == "SL" else 0 for r in records], dtype=np.int64)
        vec = compute_vector_sl_drift_from_arrays(ts_arr, sl_arr, include_daily_series=True)
        self.assertEqual(vec, ref)

    def test_interval_index_and_daily_cum_r(self) -> None:
        idx = IntervalIndex([(10, 100, "a"), (20, 40, "b"), (200, 250, "c")])
        self.assertEqual(idx.all_covering(30), ["a", "b"])
        self.assertEqual(idx.first_covering(90), "a")
        self.assertIsNone(idx.first_covering(150))
        self.assertEqual(idx.first_covering(250), "c")

        d1 = int(pd.Timestamp("2026-12-01T02:00:00Z").timestamp() * 1000)
        d2 = int(pd.Timestamp("2026-12-02T02:00:00Z").timestamp() * 1000)
        ledger = DailyCumulativeRLedger.from_events([d1, d1 + 1000, d2], [-1.0, -2.0, -1.5])
        self.assertAlmostEqual(ledger.realized_r_at(d1 - 1), 0.0)
        self.assertAlmostEqual(ledger.realized_r_at(d1), -1.0)
        self.assertAlmostEqual(ledger.realized_r_at(d1 + 5000), -3.0)
        self.assertAlmostEqual(ledger.realized_r_at(d2 + 1000), -1.5)

    def test_canonical_trade_ledger_and_metrics(self) -> None:
        df = pd.DataFrame(
            {
                "flow_id": ["X2", "X2", "X2"],
                "symbol": ["XAUUSDc", "XAUUSDc", "XAUUSDc"],
                "side": ["buy", "sell", "buy"],
                "entry_utc": ["2026-12-01T01:00:00Z", "2026-12-02T01:00:00Z", "2026-12-03T01:00:00Z"],
                "exit_utc": ["2026-12-01T02:00:00Z", "2026-12-02T02:00:00Z", "2026-12-03T02:00:00Z"],
                "entry": [100.0, 100.0, 100.0],
                "sl": [99.0, 101.0, 99.0],
                "tp": [101.5, 98.5, 101.5],
                "risk": [1.0, 1.0, 1.0],
                "r_mult": [1.5, -1.0, 0.5],
                "outcome": ["TP", "SL", "TRAIL"],
                "tick_exact": [True, True, False],
            }
        )
        ledger = CanonicalTradeLedger.from_dataframe(df)
        self.assertEqual(ledger.size, 3)
        m = ledger.metrics()
        self.assertEqual(m, {"n": 3, "net_r": 1.0, "pf": 2.0, "wr_pct": 66.7, "sl_pct": 33.3, "exp_r": 0.333, "max_dd_r": 1.0})
        self.assertEqual(compute_vector_metrics([]), {"n": 0, "net_r": 0.0, "pf": 0.0, "wr_pct": 0.0, "sl_pct": 0.0, "exp_r": 0.0, "max_dd_r": 0.0})


if __name__ == "__main__":
    unittest.main()

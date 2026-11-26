import unittest
from pathlib import Path
import sys

import numpy as np

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "scripts"))

import tuning_common as tc  # noqa: E402
import tuning_report as tr  # noqa: E402


class TuningPipelineUnitTests(unittest.TestCase):
    def test_sl_distance_respects_floor_and_us_session_expansion(self) -> None:
        # BTC Swing Intraday sàn Á = 280, phiên Mỹ (15h UTC) mở rộng x1.25 = 350
        dist_asia, bound_asia = tc.sl_distance("BTCUSDc", "buy", 60000.0, 59950.0, 200.0, 0.45, hour_utc=5)
        dist_us, bound_us = tc.sl_distance("BTCUSDc", "buy", 60000.0, 59950.0, 200.0, 0.45, hour_utc=15)
        self.assertEqual((dist_asia, bound_asia), (280.0, "floor"))
        self.assertEqual((dist_us, bound_us), (350.0, "floor"))

    def test_buffer_above_06_is_identical_due_to_live_cap(self) -> None:
        # XAU Swing Intraday bounds [6.0, 18.0]; struct_extreme=3506 (+6), ATR=10 -> cap 0.6*10 = 6 -> dist = 12.0 ("structure")
        d1, b1 = tc.sl_distance("XAUUSDc", "sell", 3500.0, 3506.0, 10.0, 0.65, hour_utc=8)
        d2, b2 = tc.sl_distance("XAUUSDc", "sell", 3500.0, 3506.0, 10.0, 1.20, hour_utc=8)
        self.assertEqual(b1, "structure")
        self.assertEqual(b2, "structure")
        self.assertAlmostEqual(d1, 12.0)
        self.assertAlmostEqual(d1, d2)

    def test_simulate_trade_be_and_opposing_pool_tp(self) -> None:
        # Entry tại bar 0 = 3500, SL dist = 8.0 -> BE 1.2R kích hoạt ở 3509.6 (+be_offset 0.60 => SL=3500.60)
        # Opposing pool tại 3516.0 (= 2.0R >= 1.5*8.0 = 12.0, nằm trong [10.0, 36.0]) => TP = 3516.0 (2.0R)
        highs = np.array([3501.0, 3510.0, 3516.5])
        lows = np.array([3499.0, 3502.0, 3505.0])
        closes = np.array([3500.0, 3509.8, 3516.0])
        res = tc.simulate_trade(
            highs, lows, closes, 0, "buy", 3500.0, 8.0, tc.PRIMARY_RR, "XAUUSDc", opposing_target=3516.0
        )
        self.assertEqual(res["outcome"], "WIN")
        self.assertAlmostEqual(res["r"], 2.0)

        # Chạm 1.2R (+9.6 => 3509.6) rồi quay lại đụng SL+be_offset (3500.60) => BE
        highs_be = np.array([3501.0, 3510.0, 3508.0])
        lows_be = np.array([3499.0, 3502.0, 3500.4])
        closes_be = np.array([3500.0, 3509.0, 3500.5])
        res_be = tc.simulate_trade(highs_be, lows_be, closes_be, 0, "buy", 3500.0, 8.0, tc.PRIMARY_RR, "XAUUSDc")
        self.assertEqual(res_be["outcome"], "BE")
        self.assertGreater(res_be["r"], 0.0)

    def test_decide_enforces_cooldown_and_gates(self) -> None:
        base_keys = {(f"2026-11-2{d} 01:00", "L1", "buy") for d in range(6)}
        cand_keys = base_keys | {(f"2026-11-2{d} 05:00", "L1", "buy") for d in range(5)}
        table = {
            0.85: {"n": 18, "exp": 0.22, "sum_r": 4.0, "h1": 0.20, "h2": 0.24, "trade_keys": cand_keys,
                   "daily_r": {"2026-11-21": 1.5, "2026-11-22": 1.5, "2026-11-23": 2.5}},
            0.95: {"n": 15, "exp": 0.05, "sum_r": 0.75, "h1": 0.05, "h2": 0.05, "trade_keys": base_keys,
                   "daily_r": {"2026-11-21": 0.5, "2026-11-22": 0.0, "2026-11-23": 0.25}},
            1.05: {"n": 16, "exp": 0.28, "sum_r": 4.48, "h1": 0.25, "h2": 0.31, "trade_keys": cand_keys,
                   "daily_r": {"2026-11-21": 1.5, "2026-11-22": 1.5, "2026-11-23": 2.5}},
        }
        # Khi có cooldown -> bị khóa
        d_cd = tr.decide("BTCUSDc", "displacement_mult", 0.95, table, coverage_ok=True, cooldown_since="2026-11-25 04:00 UTC")
        self.assertEqual(d_cd["decision"], "cooldown")

        # Khi không cooldown và vượt đủ 7 cổng -> đề xuất 1.05
        d_ok = tr.decide("BTCUSDc", "displacement_mult", 0.95, table, coverage_ok=True, cooldown_since=None)
        self.assertEqual(d_ok["decision"], "change")
        self.assertEqual(d_ok["to"], 1.05)
        self.assertEqual(d_ok["cli"], "--displacement 1.05")


if __name__ == "__main__":
    unittest.main()

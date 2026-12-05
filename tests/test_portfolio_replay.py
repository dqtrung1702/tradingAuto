import sys
import unittest
from pathlib import Path
from types import SimpleNamespace

import pandas as pd

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "scripts"))

import portfolio_replay as pr  # noqa: E402


def _t(symbol, flow, entry, exit_, r, tick=True):
    return SimpleNamespace(
        symbol=symbol,
        flow_id=flow,
        entry_utc=pd.Timestamp(entry, tz="UTC"),
        exit_utc=pd.Timestamp(exit_, tz="UTC"),
        r_mult=r,
        tick_exact=tick,
    )


class PortfolioReplayTests(unittest.TestCase):
    def test_flows_are_independent_same_side_and_simultaneous(self) -> None:
        trades = [
            _t("XAUUSDc", "L1", "2026-12-01 01:00", "2026-12-01 05:00", 1.6),
            _t("XAUUSDc", "L4", "2026-12-01 01:05", "2026-12-01 04:00", -1.0),
            _t("XAUUSDc", "L9", "2026-12-01 01:10", "2026-12-01 06:00", 1.5),
        ]
        res = pr.replay_portfolio(trades)
        self.assertEqual(len(res.accepted), 3)
        self.assertEqual(len(res.rejected), 0)
        self.assertEqual(res.peak_open, 3)
        self.assertAlmostEqual(res.peak_open_risk_pct, 6.0)

    def test_same_flow_cannot_hold_two_positions(self) -> None:
        trades = [
            _t("BTCUSDc", "B3", "2026-12-01 01:00", "2026-12-01 05:00", 1.0),
            _t("BTCUSDc", "B3", "2026-12-01 03:00", "2026-12-01 04:00", 1.0),
        ]
        res = pr.replay_portfolio(trades)
        self.assertEqual(len(res.accepted), 1)
        self.assertEqual(res.rejected[0][1], "flow_busy")

    def test_daily_stop_is_per_flow_not_global(self) -> None:
        trades = [
            _t("XAUUSDc", "L4", "2026-12-01 01:00", "2026-12-01 02:00", -1.5),
            _t("XAUUSDc", "L4", "2026-12-01 02:10", "2026-12-01 03:00", -1.5),
            # L4 đã lỗ -3.0R trong ngày -> lệnh tiếp theo của L4 bị loại
            _t("XAUUSDc", "L4", "2026-12-01 04:00", "2026-12-01 05:00", 2.0),
            # Luồng L9 không bị ảnh hưởng
            _t("XAUUSDc", "L9", "2026-12-01 04:00", "2026-12-01 05:00", 2.0),
            # Sang ngày UTC mới L4 được mở lại
            _t("XAUUSDc", "L4", "2026-12-02 01:00", "2026-12-02 02:00", 1.0),
        ]
        res = pr.replay_portfolio(trades)
        self.assertEqual(len(res.rejected), 1)
        self.assertEqual(res.rejected[0][1], "flow_daily_stop")
        self.assertEqual(res.rejected[0][0].flow_id, "L4")
        self.assertEqual(len(res.accepted), 4)

    def test_daily_stop_not_applied_to_forex(self) -> None:
        trades = [
            _t("EURUSDc", "L2", "2026-12-01 01:00", "2026-12-01 02:00", -1.5),
            _t("EURUSDc", "L2", "2026-12-01 02:10", "2026-12-01 03:00", -1.5),
            _t("EURUSDc", "L2", "2026-12-01 04:00", "2026-12-01 05:00", 1.0),
        ]
        res = pr.replay_portfolio(trades)
        self.assertEqual(len(res.accepted), 3)

    def test_equity_compounding_drawdown_and_tick_ratio(self) -> None:
        trades = [
            _t("XAUUSDc", "L1", "2026-12-01 01:00", "2026-12-01 02:00", 1.0, tick=True),
            _t("XAUUSDc", "L1", "2026-12-01 03:00", "2026-12-01 04:00", -1.0, tick=False),
        ]
        res = pr.replay_portfolio(trades, start_equity=1000.0)
        # +1R: 1000 -> 1020 ; -1R: 1020 -> 999.6
        self.assertAlmostEqual(res.final_equity, 999.6, places=6)
        self.assertAlmostEqual(res.max_drawdown_pct, 2.0, places=6)
        self.assertEqual((res.tick_exact, res.ohlc_fallback), (1, 1))
        self.assertIn("PORTFOLIO REPLAY", pr.format_replay_report(res))


if __name__ == "__main__":
    unittest.main()

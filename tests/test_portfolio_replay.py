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
            _t("XAUUSDc", "X1", "2026-12-01 01:00", "2026-12-01 05:00", 1.6),
            _t("XAUUSDc", "L8", "2026-12-01 01:05", "2026-12-01 04:00", -1.0),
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
            _t("XAUUSDc", "X1", "2026-12-01 01:00", "2026-12-01 02:00", -1.5),
            _t("XAUUSDc", "X1", "2026-12-01 02:10", "2026-12-01 03:00", -1.5),
            # X1 đã lỗ -3.0R trong ngày -> lệnh tiếp theo của X1 bị loại
            _t("XAUUSDc", "X1", "2026-12-01 04:00", "2026-12-01 05:00", 2.0),
            # Luồng L9 không bị ảnh hưởng
            _t("XAUUSDc", "L9", "2026-12-01 04:00", "2026-12-01 05:00", 2.0),
            # Sang ngày UTC mới X1 được mở lại
            _t("XAUUSDc", "X1", "2026-12-02 01:00", "2026-12-02 02:00", 1.0),
        ]
        res = pr.replay_portfolio(trades)
        self.assertEqual(len(res.rejected), 1)
        self.assertEqual(res.rejected[0][1], "flow_daily_stop")
        self.assertEqual(res.rejected[0][0].flow_id, "X1")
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

    def test_tick_data_quality_and_immutable_backtest_manifest(self) -> None:
        import json
        import tempfile
        from datetime import datetime, timezone
        import numpy as np
        import backtest_live_parity as blp

        start_utc = pd.Timestamp("2026-12-01 00:00:00", tz="UTC")
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            stream = blp.SymbolPriceStream("XAUUSDc", {}, start_utc, tmp_path)
            empty_dq = stream.data_quality_summary(start_utc, is_24_7=False)
            self.assertFalse(empty_dq["has_tick_data"])
            self.assertEqual(empty_dq["quality_warning"], "no_ticks_ohlc_fallback_only")

            base_ms = int(start_utc.timestamp() * 1000)
            # 1 intraday gap = 150s (>120s), plus 1 weekend gap = 48h (>6h, excluded for XAUUSDc)
            stream.tick_msc = np.array(
                [base_ms + 1_000, base_ms + 151_000, base_ms + 151_000 + 48 * 3600_000],
                dtype=np.int64,
            )
            dq = stream.data_quality_summary(start_utc, is_24_7=False)
            self.assertTrue(dq["has_tick_data"])
            self.assertEqual(dq["tick_count"], 3)
            self.assertEqual(dq["stale_gaps_gt_120s_count"], 1)
            self.assertAlmostEqual(dq["max_intraday_tick_gap_sec"], 150.0, places=1)

            trades = [
                SimpleNamespace(
                    symbol="XAUUSDc", flow_id="L1", side="buy",
                    entry_utc=start_utc, exit_utc=start_utc + pd.Timedelta(hours=1),
                    entry=3000.0, sl=2990.0, final_sl=2990.0, tp=3020.0, final_tp=3020.0,
                    exit_px=3020.0, risk=10.0, volume=0.01, outcome="TP", r_mult=2.0,
                    tick_exact=True, note="ok", lifecycle_note="",
                ),
                SimpleNamespace(
                    symbol="BTCUSDc", flow_id="B1", side="sell",
                    entry_utc=start_utc, exit_utc=start_utc + pd.Timedelta(hours=2),
                    entry=90000.0, sl=90500.0, final_sl=90500.0, tp=89000.0, final_tp=89000.0,
                    exit_px=90500.0, risk=500.0, volume=0.01, outcome="SL", r_mult=-1.0,
                    tick_exact=False, note="ok", lifecycle_note="",
                ),
            ]
            manifest = blp.build_backtest_run_manifest(
                cli_args="--symbols XAUUSDc,BTCUSDc --days 4",
                start_utc=start_utc,
                config_snapshot={"XAUUSDc": {"swing_left": 3}},
                cost_model={"commission_per_lot_usd": 0.0, "swap_free_exness_cent": True},
                data_quality_by_symbol={"XAUUSDc": dq},
                trades=trades,
                now_utc=datetime(2026, 12, 6, 3, 0, 0, tzinfo=timezone.utc),
            )
            self.assertEqual(len(manifest["config_sha256"]), 64)
            self.assertEqual(manifest["cost_model"]["commission_per_lot_usd"], 0.0)
            self.assertEqual(manifest["execution_source_split"]["tick_exact"]["n"], 1)
            self.assertEqual(manifest["execution_source_split"]["ohlc_fallback"]["n"], 1)

            man_dir = tmp_path / "manifests"
            p1 = blp.save_backtest_run_manifest(manifest, manifest_dir=man_dir)
            p2 = blp.save_backtest_run_manifest(manifest, manifest_dir=man_dir)
            self.assertTrue(p1.exists())
            self.assertTrue(p2.exists())
            self.assertNotEqual(p1, p2)
            self.assertTrue(p2.name.endswith("_2.json"))
            loaded = json.loads(p1.read_text(encoding="utf-8"))
            self.assertEqual(loaded["run_id"], manifest["run_id"])

    def test_daily_stop_applies_to_ustec_and_usoil_and_news_window_currencies(self) -> None:
        from unittest.mock import patch
        import backtest_live_parity as blp
        from portfolio_replay import _is_daily_stop_symbol

        self.assertTrue(_is_daily_stop_symbol("USTECc"))
        self.assertTrue(_is_daily_stop_symbol("USOILc"))
        self.assertFalse(_is_daily_stop_symbol("EURUSDc"))

        fake_map = {
            "news_blackout_windows": [
                {
                    "title": "ECB Rate Decision",
                    "currencies": ["EUR"],
                    "start_utc": "2026-12-08T13:00:00+00:00",
                    "end_utc": "2026-12-08T14:00:00+00:00",
                },
                {
                    "title": "US CPI",
                    "currencies": ["USD"],
                    "start_utc": "2026-12-08T13:10:00+00:00",
                    "end_utc": "2026-12-08T13:55:00+00:00",
                },
            ]
        }
        with patch("app.liquidity_context.load_liquidity_map", return_value=fake_map):
            xau_wins = blp._precompute_news_windows_msc("XAUUSDc")
            eur_wins = blp._precompute_news_windows_msc("EURUSDc")
        self.assertEqual([w[2] for w in xau_wins], ["US CPI"])
        self.assertEqual(len(eur_wins), 2)

    def test_btc_same_side_sl_cooldown_4h(self) -> None:
        t1 = SimpleNamespace(
            symbol="BTCUSDc", flow_id="B1", side="sell", outcome="SL",
            entry_utc=pd.Timestamp("2026-12-09 02:30", tz="UTC"),
            exit_utc=pd.Timestamp("2026-12-09 07:08", tz="UTC"),
            r_mult=-1.0, tick_exact=True,
        )
        t2_b3_independent = SimpleNamespace(
            symbol="BTCUSDc", flow_id="B3", side="sell", outcome="SL",
            entry_utc=pd.Timestamp("2026-12-09 09:30", tz="UTC"),
            exit_utc=pd.Timestamp("2026-12-09 10:20", tz="UTC"),
            r_mult=-1.0, tick_exact=True,
        )
        t3_opposite_ok = SimpleNamespace(
            symbol="BTCUSDc", flow_id="B4", side="buy", outcome="TP",
            entry_utc=pd.Timestamp("2026-12-09 08:00", tz="UTC"),
            exit_utc=pd.Timestamp("2026-12-09 10:00", tz="UTC"),
            r_mult=1.6, tick_exact=True,
        )
        t4_b1_within_cd = SimpleNamespace(
            symbol="BTCUSDc", flow_id="B1", side="sell", outcome="TP",
            entry_utc=pd.Timestamp("2026-12-09 09:45", tz="UTC"),
            exit_utc=pd.Timestamp("2026-12-09 11:00", tz="UTC"),
            r_mult=1.5, tick_exact=True,
        )
        t5_after_cd_ok = SimpleNamespace(
            symbol="BTCUSDc", flow_id="B3", side="sell", outcome="TP",
            entry_utc=pd.Timestamp("2026-12-09 14:30", tz="UTC"),
            exit_utc=pd.Timestamp("2026-12-09 16:00", tz="UTC"),
            r_mult=1.5, tick_exact=True,
        )
        res_default = pr.replay_portfolio([t1, t2_b3_independent, t3_opposite_ok, t4_b1_within_cd, t5_after_cd_ok])
        self.assertEqual([t.flow_id for t in res_default.accepted], ["B1", "B4", "B3", "B1", "B3"])
        self.assertEqual(len(res_default.rejected), 0)

        res_opt_cd = pr.replay_portfolio(
            [t1, t2_b3_independent, t3_opposite_ok, t4_b1_within_cd, t5_after_cd_ok],
            btc_sl_cooldown_hours=4.0,
        )
        self.assertEqual([t.flow_id for t in res_opt_cd.accepted], ["B1", "B4", "B3", "B3"])
        self.assertEqual(len(res_opt_cd.rejected), 1)
        self.assertEqual(res_opt_cd.rejected[0][0].flow_id, "B1")
        self.assertEqual(res_opt_cd.rejected[0][1], "btc_same_side_sl_cooldown_4h")


if __name__ == "__main__":
    unittest.main()

from __future__ import annotations

import json
from pathlib import Path
import unittest

import numpy as np
import pandas as pd

from app.experimental_flows import (
    DEFAULT_EXPERIMENTAL_FLOWS,
    evaluate_range_mean_reversion_signal,
    in_session_window,
)


class NewExperimentalFlowsConfigTests(unittest.TestCase):
    def test_x9_x10_b11_present_in_defaults_with_isolated_dbs(self) -> None:
        by_id = {cfg.flow_id: cfg for cfg in DEFAULT_EXPERIMENTAL_FLOWS}
        self.assertIn("X9", by_id)
        self.assertIn("X10", by_id)
        self.assertIn("B11", by_id)

        x9 = by_id["X9"]
        self.assertEqual(x9.symbol, "XAUUSDc")
        self.assertEqual(x9.poi_kind, "unicorn")
        self.assertAlmostEqual(x9.primary_rr, 1.80)
        self.assertEqual(x9.db_path, "data/xau_x9_paper_trading.sqlite3")
        self.assertAlmostEqual(x9.sl_min_dist, 10.0)
        self.assertAlmostEqual(x9.sl_max_dist, 22.0)

        x10 = by_id["X10"]
        self.assertEqual(x10.symbol, "XAUUSDc")
        self.assertEqual(x10.poi_kind, "ict_2022")
        self.assertEqual(x10.trigger_tf, "3min")
        self.assertEqual(x10.setup_tf, "9min")
        self.assertEqual(x10.macro_tf, "45min")
        self.assertEqual(x10.swing_left, 3)
        self.assertTrue(x10.align_setup_bias)
        self.assertTrue(x10.london_ny_only)
        self.assertAlmostEqual(x10.primary_rr, 1.80)
        self.assertEqual(x10.db_path, "data/xau_x10_paper_trading.sqlite3")
        self.assertAlmostEqual(x10.sl_min_dist, 10.0)
        self.assertAlmostEqual(x10.sl_max_dist, 22.0)

        b11 = by_id["B11"]
        self.assertEqual(b11.symbol, "BTCUSDc")
        self.assertEqual(b11.poi_kind, "unicorn")
        self.assertEqual(b11.trigger_tf, "3min")
        self.assertEqual(b11.setup_tf, "9min")
        self.assertEqual(b11.macro_tf, "1h")
        self.assertEqual(b11.swing_left, 2)
        self.assertAlmostEqual(b11.displacement_mult, 0.79)
        self.assertAlmostEqual(b11.primary_rr, 1.60)
        self.assertEqual(b11.db_path, "data/btc_b11_paper_trading.sqlite3")
        self.assertAlmostEqual(b11.sl_min_dist, 420.0)
        self.assertAlmostEqual(b11.sl_max_dist, 1000.0)

        db_paths = [cfg.db_path for cfg in DEFAULT_EXPERIMENTAL_FLOWS]
        self.assertEqual(len(db_paths), len(set(db_paths)))

    def test_x9_x10_b11_parity_with_flows_seed_json(self) -> None:
        seed_path = Path("configs/flows_seed.json")
        seed = json.loads(seed_path.read_text(encoding="utf-8"))
        by_id = {cfg.flow_id: cfg for cfg in DEFAULT_EXPERIMENTAL_FLOWS}

        for fid in ("X9", "X10", "X11", "B11", "B12"):
            self.assertIn(fid, seed)
            row = seed[fid]
            cfg = by_id[fid]
            self.assertEqual(row["symbol"], cfg.symbol)
            self.assertEqual(row["poi_kind"], cfg.poi_kind)
            self.assertEqual(row["trigger_tf"], cfg.trigger_tf)
            self.assertEqual(row["setup_tf"], cfg.setup_tf)
            self.assertEqual(row["macro_tf"], cfg.macro_tf)
            self.assertEqual(bool(row["align_setup_bias"]), cfg.align_setup_bias)
            self.assertEqual(int(row["swing_left"]), cfg.swing_left)
            self.assertAlmostEqual(float(row["primary_rr"]), cfg.primary_rr)
            self.assertEqual(row["db_path"], cfg.db_path)
            self.assertAlmostEqual(float(row["sl_min_dist"]), cfg.sl_min_dist)
            self.assertAlmostEqual(float(row["sl_max_dist"]), cfg.sl_max_dist)

    def test_b10_redesign_config_and_seed_parity(self) -> None:
        seed = json.loads(Path("configs/flows_seed.json").read_text(encoding="utf-8"))
        by_id = {cfg.flow_id: cfg for cfg in DEFAULT_EXPERIMENTAL_FLOWS}
        b10 = by_id["B10"]
        row = seed["B10"]
        self.assertTrue(b10.asia_weekend_only)
        self.assertTrue(b10.require_sweep_confirm)
        self.assertEqual(b10.sweep_lookback_bars, 8)
        self.assertAlmostEqual(b10.same_side_sl_cooldown_hours, 12.0)
        self.assertAlmostEqual(float(b10.min_opposing_htf_ob_room_r or 0.0), 1.0)
        self.assertEqual(bool(row["asia_weekend_only"]), b10.asia_weekend_only)
        self.assertEqual(bool(row["require_sweep_confirm"]), b10.require_sweep_confirm)
        self.assertEqual(int(row["sweep_lookback_bars"]), b10.sweep_lookback_bars)
        self.assertAlmostEqual(float(row["same_side_sl_cooldown_hours"]), b10.same_side_sl_cooldown_hours)
        self.assertAlmostEqual(float(row["min_opposing_htf_ob_room_r"]), float(b10.min_opposing_htf_ob_room_r or 0.0))

        j1 = by_id["J1"]
        self.assertFalse(j1.asia_weekend_only)
        self.assertFalse(j1.require_sweep_confirm)
        self.assertEqual(j1.sweep_lookback_bars, 4)
        self.assertAlmostEqual(j1.same_side_sl_cooldown_hours, 0.0)

    def test_all_11_btc_flows_code_and_seed_strategy_parity(self) -> None:
        from dataclasses import asdict
        from app.experimental_flows import DEFAULT_BTC_FLOWS

        seed = json.loads(Path("configs/flows_seed.json").read_text(encoding="utf-8"))
        op_keys = {"live_mode", "initial_balance", "enabled", "db_path"}
        btc_ids = [cfg.flow_id for cfg in DEFAULT_BTC_FLOWS]
        self.assertEqual(btc_ids, ["B1", "B2", "B3", "B4", "B5", "B6", "B7", "B8", "B9", "B10", "B11", "B12"])

        by_id = {cfg.flow_id: cfg for cfg in DEFAULT_BTC_FLOWS}
        self.assertAlmostEqual(float(by_id["B2"].min_opposing_htf_ob_room_r or 0.0), 0.87)
        self.assertEqual((by_id["B3"].trigger_tf, by_id["B3"].setup_tf, by_id["B3"].macro_tf), ("5min", "15min", "1h"))
        self.assertAlmostEqual(by_id["B7"].buffer_atr_mult, 0.50)
        self.assertEqual((by_id["B8"].trigger_tf, by_id["B8"].setup_tf, by_id["B8"].macro_tf), ("3min", "9min", "1h"))
        self.assertAlmostEqual(float(by_id["B10"].min_opposing_htf_ob_room_r or 0.0), 1.0)

        for cfg in DEFAULT_BTC_FLOWS:
            self.assertIn(cfg.flow_id, seed)
            seed_row = seed[cfg.flow_id]
            code_row = asdict(cfg)
            for key, code_val in code_row.items():
                if key in op_keys:
                    continue
                self.assertEqual(seed_row.get(key), code_val, f"{cfg.flow_id}.{key} mismatch")

    def test_in_session_window_asia_weekend_only(self) -> None:
        for h in (22, 23, 0, 3, 6):
            self.assertTrue(in_session_window(h, london_ny_only=False, asia_weekend_only=True, weekday_utc=2))
        for h in (7, 10, 14, 18, 21):
            self.assertFalse(in_session_window(h, london_ny_only=False, asia_weekend_only=True, weekday_utc=2))
        for wd in (5, 6):
            for h in (0, 8, 14, 20, 23):
                self.assertTrue(in_session_window(h, london_ny_only=False, asia_weekend_only=True, weekday_utc=wd))

    def test_range_mean_reversion_sweep_confirm_buy_and_sell_symmetry(self) -> None:
        def _flat_df(n: int, freq: str, base: float = 100.0, amp: float = 0.2) -> pd.DataFrame:
            ts = pd.date_range("2026-10-01", periods=n, freq=freq, tz="UTC")
            idx = np.arange(n, dtype=float)
            close = base + amp * np.sin(idx)
            return pd.DataFrame({
                "datetime": ts,
                "open": close - 0.05,
                "high": close + 0.3,
                "low": close - 0.3,
                "close": close,
                "volume": 100.0,
            })

        setup_df = _flat_df(40, "1h", 100.0, amp=2.0)
        macro_df = _flat_df(40, "4h", 100.0, amp=0.5)

        trig_sell = _flat_df(45, "15min", 100.0, amp=0.2)
        trig_sell.loc[25, ["open", "high", "low", "close"]] = [100.5, 102.5, 100.0, 100.4]
        trig_sell.loc[42, ["open", "high", "low", "close"]] = [101.2, 104.5, 101.0, 102.5]
        trig_sell.loc[44, ["open", "high", "low", "close"]] = [102.2, 102.3, 101.4, 101.6]
        side_s, z_s, rsn_s = evaluate_range_mean_reversion_signal(
            trig_df=trig_sell, setup_df=setup_df, macro_df=macro_df,
            require_sweep_confirm=True, sweep_lookback_bars=8,
        )
        self.assertEqual(side_s, "sell", rsn_s)
        self.assertIsNotNone(z_s)

        trig_sell_nosweep = trig_sell.copy()
        trig_sell_nosweep.loc[33, ["open", "high", "low", "close"]] = [100.1, 106.0, 100.0, 100.2]
        side_ns, _, _ = evaluate_range_mean_reversion_signal(
            trig_df=trig_sell_nosweep, setup_df=setup_df, macro_df=macro_df,
            require_sweep_confirm=True, sweep_lookback_bars=8,
        )
        self.assertIsNone(side_ns)

        trig_buy = _flat_df(45, "15min", 100.0, amp=0.2)
        trig_buy.loc[25, ["open", "high", "low", "close"]] = [99.5, 100.0, 97.5, 99.6]
        trig_buy.loc[42, ["open", "high", "low", "close"]] = [98.8, 99.0, 95.5, 97.5]
        trig_buy.loc[44, ["open", "high", "low", "close"]] = [97.8, 98.6, 97.7, 98.4]
        side_b, z_b, rsn_b = evaluate_range_mean_reversion_signal(
            trig_df=trig_buy, setup_df=setup_df, macro_df=macro_df,
            require_sweep_confirm=True, sweep_lookback_bars=8,
        )
        self.assertEqual(side_b, "buy", rsn_b)
        self.assertIsNotNone(z_b)

    def test_range_mean_reversion_fails_closed_on_nan_setup_adx(self) -> None:
        from unittest.mock import patch
        from app.experimental_flows import evaluate_range_mean_reversion_signal

        def _flat_df(n: int, freq: str, base: float, amp: float) -> pd.DataFrame:
            ts = pd.date_range("2026-10-01", periods=n, freq=freq, tz="UTC")
            idx = np.arange(n, dtype=float)
            close = base + amp * np.sin(idx)
            return pd.DataFrame({
                "datetime": ts,
                "open": close - 0.05,
                "high": close + 0.3,
                "low": close - 0.3,
                "close": close,
                "volume": 100.0,
            })

        setup_df = _flat_df(40, "1h", 100.0, amp=2.0)
        macro_df = _flat_df(42, "4h", 100.0, amp=0.5)
        trig_sell = _flat_df(45, "15min", 100.0, amp=0.2)

        def _fake_adx(df: pd.DataFrame, period: int = 14) -> pd.Series:
            if len(df) == len(setup_df):
                return pd.Series([np.nan] * len(df), index=df.index)
            return pd.Series([15.0] * len(df), index=df.index)

        with patch("app.experimental_flows.adx", side_effect=_fake_adx):
            side, zone, reason = evaluate_range_mean_reversion_signal(
                trig_df=trig_sell, setup_df=setup_df, macro_df=macro_df,
            )
        self.assertIsNone(side)
        self.assertIsNone(zone)
        self.assertIn("ADX Setup", reason)

    def test_ict_2022_seen_zones_blocks_reentry_only_after_successful_entry(self) -> None:
        from datetime import datetime, timezone
        from decimal import Decimal
        from pathlib import Path
        import tempfile
        from unittest.mock import MagicMock, patch
        from app.experimental_flows import ExperimentalFlowConfig, ExperimentalFlowRunner
        from app.paper_trading import Quote
        from app.smc_strategy import SMCZone

        with tempfile.TemporaryDirectory() as tmpdir:
            cfg = ExperimentalFlowConfig(
                flow_id="X10",
                name="Test X10",
                poi_kind="ict_2022",
                symbol="XAUUSDc",
                trigger_tf="5min",
                setup_tf="1h",
                macro_tf="4h",
                db_path=str(Path(tmpdir) / "x10.sqlite3"),
                london_ny_only=False,
                align_setup_bias=False,
            )
            from app.config import get_settings
            runner = ExperimentalFlowRunner(cfg, MagicMock(), get_settings())
            ts_index = pd.date_range("2026-10-01 08:00", periods=30, freq="5min", tz="UTC")
            trig_df = pd.DataFrame({
                "datetime": ts_index,
                "open": [3650.0] * 30,
                "high": [3652.0] * 30,
                "low": [3648.0] * 30,
                "close": [3651.0] * 30,
                "volume": [100.0] * 30,
            })
            setup_df = trig_df.copy()
            zone = SMCZone(
                kind="fvg",
                side="buy",
                lower=3649.0,
                upper=3650.5,
                formed_at=ts_index[-2],
            )
            quote = Quote(
                symbol="XAUUSDc",
                bid=Decimal("3651.0"),
                ask=Decimal("3651.2"),
                time_msc=int(datetime(2026, 10, 1, 10, 30, tzinfo=timezone.utc).timestamp() * 1000),
                cursor=0,
            )
            with patch("app.experimental_flows.find_ict_2022_zones", return_value=[zone]):
                with patch.object(runner, "_execute_entry", return_value=False) as mock_exec:
                    runner._evaluate_ict_2022(
                        quote=quote,
                        trig_df=trig_df,
                        setup_df=setup_df,
                        macro_bias="buy",
                        latest_ts=ts_index[-1],
                        allow_open=True,
                        use_live=False,
                        origin_tag="auto_x10",
                    )
                    self.assertEqual(mock_exec.call_count, 1)
                    self.assertEqual(len(runner._ict_2022_seen_zones), 0)

                with patch.object(runner, "_execute_entry", return_value=True) as mock_exec:
                    runner._evaluate_ict_2022(
                        quote=quote,
                        trig_df=trig_df,
                        setup_df=setup_df,
                        macro_bias="buy",
                        latest_ts=ts_index[-1],
                        allow_open=True,
                        use_live=False,
                        origin_tag="auto_x10",
                    )
                    self.assertEqual(mock_exec.call_count, 1)
                    self.assertEqual(len(runner._ict_2022_seen_zones), 1)

                with patch.object(runner, "_execute_entry", return_value=True) as mock_exec:
                    runner._evaluate_ict_2022(
                        quote=quote,
                        trig_df=trig_df,
                        setup_df=setup_df,
                        macro_bias="buy",
                        latest_ts=ts_index[-1],
                        allow_open=True,
                        use_live=False,
                        origin_tag="auto_x10",
                    )
                    self.assertEqual(mock_exec.call_count, 0)
                    self.assertIn("đã giao dịch", runner._latest_status)

    def test_late_session_setup_e21_exhaustion_symmetry_and_boundaries(self) -> None:
        from app.experimental_flows import (
            DEFAULT_EXPERIMENTAL_FLOWS,
            check_late_session_setup_e21_exhaustion,
            resolve_effective_flow_configs,
        )

        x7_default = next(c for c in DEFAULT_EXPERIMENTAL_FLOWS if c.flow_id == "X7")
        self.assertEqual(x7_default.late_session_start_utc, 15)
        self.assertAlmostEqual(float(x7_default.late_session_max_setup_e21_stretch_atr), 1.5)
        x7_seed = next(c for c in resolve_effective_flow_configs() if c.flow_id == "X7")
        self.assertEqual(x7_seed.late_session_start_utc, 15)
        self.assertAlmostEqual(float(x7_seed.late_session_max_setup_e21_stretch_atr), 1.5)

        ts_1h = pd.date_range("2026-12-20 00:00", periods=40, freq="1h", tz="UTC")
        flat_sell = pd.DataFrame(
            {
                "datetime": ts_1h,
                "open": [3650.0] * 40,
                "high": [3655.0] * 40,
                "low": [3645.0] * 40,
                "close": [3650.0] * 40,
            }
        )
        bar_14 = pd.Timestamp("2026-12-21T14:45:00Z")
        bar_15 = pd.Timestamp("2026-12-21T15:00:00Z")

        self.assertEqual(
            check_late_session_setup_e21_exhaustion(flat_sell, 3620.0, "sell", bar_15, None, 1.5),
            (False, None),
        )
        self.assertEqual(
            check_late_session_setup_e21_exhaustion(flat_sell, 3620.0, "sell", bar_14, 15, 1.5),
            (False, None),
        )
        self.assertEqual(
            check_late_session_setup_e21_exhaustion(flat_sell.iloc[:15], 3620.0, "sell", bar_15, 15, 1.5),
            (False, None),
        )

        blocked_sell, st_sell = check_late_session_setup_e21_exhaustion(
            flat_sell, 3630.0, "sell", bar_15, 15, 1.5
        )
        self.assertTrue(blocked_sell)
        self.assertGreater(float(st_sell), 1.5)

        ok_sell, st_sell_ok = check_late_session_setup_e21_exhaustion(
            flat_sell, 3636.0, "sell", bar_15, 15, 1.5
        )
        self.assertFalse(ok_sell)
        self.assertLessEqual(float(st_sell_ok), 1.5)

        blocked_buy, st_buy = check_late_session_setup_e21_exhaustion(
            flat_sell, 3670.0, "buy", bar_15, 15, 1.5
        )
        self.assertTrue(blocked_buy)
        self.assertGreater(float(st_buy), 1.5)

        ok_buy, st_buy_ok = check_late_session_setup_e21_exhaustion(
            flat_sell, 3664.0, "buy", bar_15, 15, 1.5
        )
        self.assertFalse(ok_buy)
        self.assertLessEqual(float(st_buy_ok), 1.5)

    def test_b9_config_seed_and_safe_patch_parity(self) -> None:
        from tools.radartrading_ops.safe_patch import _validate_and_draft_experimental_config

        seed = json.loads(Path("configs/flows_seed.json").read_text(encoding="utf-8"))
        by_id = {cfg.flow_id: cfg for cfg in DEFAULT_EXPERIMENTAL_FLOWS}
        b9 = by_id["B9"]
        x8 = by_id["X8"]
        row = seed["B9"]

        self.assertIsNone(x8.max_box_width_atr)
        self.assertAlmostEqual(float(b9.max_box_width_atr or 0.0), 4.20)
        self.assertAlmostEqual(float(b9.max_setup_e21_stretch_atr or 0.0), 2.40)
        self.assertAlmostEqual(float(b9.min_opposing_htf_ob_room_r or 0.0), 0.80)
        self.assertAlmostEqual(float(row["max_box_width_atr"]), 4.20)
        self.assertAlmostEqual(float(row["max_setup_e21_stretch_atr"]), 2.40)
        self.assertAlmostEqual(float(row["min_opposing_htf_ob_room_r"]), 0.80)

        patched = _validate_and_draft_experimental_config(b9, {"max_box_width_atr": 3.85})
        self.assertAlmostEqual(float(patched.max_box_width_atr or 0.0), 3.85)
        cleared_zero = _validate_and_draft_experimental_config(b9, {"max_box_width_atr": 0.0})
        self.assertIsNone(cleared_zero.max_box_width_atr)
        cleared_flag = _validate_and_draft_experimental_config(b9, {"clear_max_box_width_atr": True})
        self.assertIsNone(cleared_flag.max_box_width_atr)
        with self.assertRaises(ValueError):
            _validate_and_draft_experimental_config(b9, {"max_box_width_atr": -1.0})

    def test_range_breakout_box_width_and_setup_stretch_symmetry_and_parity(self) -> None:
        from datetime import datetime, timezone
        from decimal import Decimal
        import tempfile
        from unittest.mock import MagicMock, patch
        from app.config import get_settings
        from app.experimental_flows import ExperimentalFlowConfig, ExperimentalFlowRunner
        from app.paper_trading import Quote
        from scripts.backtest_live_parity import SymbolPriceStream, backtest_breakout_flow

        def _make_frames(side: str, box_half: float, setup_offset: float) -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame]:
            ts_15 = pd.date_range("2026-11-02 00:00", periods=35, freq="15min", tz="UTC")
            base = 50_000.0
            o_list = [base] * 35
            h_list = [base + 50.0] * 35
            l_list = [base - 50.0] * 35
            c_list = [base] * 35
            h_list[20] = base + box_half
            l_list[20] = base - box_half
            if side == "buy":
                o_list[-1] = base + box_half - 10.0
                h_list[-1] = base + box_half + 70.0
                l_list[-1] = base + box_half - 30.0
                c_list[-1] = base + box_half + 60.0
            else:
                o_list[-1] = base - box_half + 10.0
                h_list[-1] = base - box_half + 30.0
                l_list[-1] = base - box_half - 70.0
                c_list[-1] = base - box_half - 60.0
            trig_df = pd.DataFrame(
                {"datetime": ts_15, "open": o_list, "high": h_list, "low": l_list, "close": c_list, "volume": [10.0] * 35}
            )

            ts_1h = pd.date_range("2026-10-30 00:00", periods=80, freq="1h", tz="UTC")
            s_base = (base - setup_offset) if side == "buy" else (base + setup_offset)
            setup_df = pd.DataFrame(
                {
                    "datetime": ts_1h,
                    "open": [s_base] * 80,
                    "high": [s_base + 100.0] * 80,
                    "low": [s_base - 100.0] * 80,
                    "close": [s_base] * 80,
                    "volume": [50.0] * 80,
                }
            )
            ts_4h = pd.date_range("2026-10-15 00:00", periods=80, freq="4h", tz="UTC")
            macro_df = pd.DataFrame(
                {
                    "datetime": ts_4h,
                    "open": [base] * 80,
                    "high": [base + 200.0] * 80,
                    "low": [base - 200.0] * 80,
                    "close": [base] * 80,
                    "volume": [100.0] * 80,
                }
            )
            return trig_df, setup_df, macro_df

        with tempfile.TemporaryDirectory() as tmpdir:
            for side in ("buy", "sell"):
                cfg = ExperimentalFlowConfig(
                    flow_id="B9",
                    name="Test B9",
                    poi_kind="range_breakout",
                    symbol="BTCUSDc",
                    trigger_tf="15min",
                    setup_tf="1h",
                    macro_tf="4h",
                    displacement_mult=0.50,
                    max_chase_atr=1.50,
                    breakout_lookback=20,
                    max_box_width_atr=4.20,
                    max_setup_e21_stretch_atr=2.40,
                    align_setup_bias=False,
                    london_ny_only=False,
                    db_path=str(Path(tmpdir) / f"b9_{side}.sqlite3"),
                )
                runner = ExperimentalFlowRunner(cfg, MagicMock(), get_settings())
                quote = Quote(
                    symbol="BTCUSDc",
                    bid=Decimal("50000.0"),
                    ask=Decimal("50010.0"),
                    time_msc=int(datetime(2026, 11, 2, 10, 0, tzinfo=timezone.utc).timestamp() * 1000),
                    cursor=0,
                )

                t_wide, s_ok, m_ok = _make_frames(side, box_half=350.0, setup_offset=0.0)
                with patch.object(runner, "_execute_entry", return_value=True) as mock_exec:
                    runner._evaluate_range_breakout(
                        quote=quote,
                        trig_df=t_wide,
                        setup_df=s_ok,
                        macro_bias=side,
                        latest_ts=t_wide["datetime"].iloc[-1],
                        allow_open=True,
                        use_live=False,
                        origin_tag="auto_b9",
                    )
                    self.assertEqual(mock_exec.call_count, 0)
                    self.assertIn("quá giãn", runner._latest_status)

                t_tight, s_stretched, _ = _make_frames(side, box_half=120.0, setup_offset=900.0)
                with patch.object(runner, "_execute_entry", return_value=True) as mock_exec:
                    runner._evaluate_range_breakout(
                        quote=quote,
                        trig_df=t_tight,
                        setup_df=s_stretched,
                        macro_bias=side,
                        latest_ts=t_tight["datetime"].iloc[-1],
                        allow_open=True,
                        use_live=False,
                        origin_tag="auto_b9",
                    )
                    self.assertEqual(mock_exec.call_count, 0)
                    self.assertIn("Anti-Climax", runner._latest_status)

                t_clean, s_clean, m_clean = _make_frames(side, box_half=120.0, setup_offset=0.0)
                with patch.object(runner, "_execute_entry", return_value=True) as mock_exec:
                    runner._evaluate_range_breakout(
                        quote=quote,
                        trig_df=t_clean,
                        setup_df=s_clean,
                        macro_bias=side,
                        latest_ts=t_clean["datetime"].iloc[-1],
                        allow_open=True,
                        use_live=False,
                        origin_tag="auto_b9",
                    )
                    self.assertEqual(mock_exec.call_count, 1)

                frames_bt = {"15min": t_wide, "1h": s_clean, "4h": m_clean}
                stream_bt = SymbolPriceStream("BTCUSDc", frames_bt, t_wide["datetime"].iloc[0], Path(tmpdir))
                with patch("scripts.backtest_live_parity.determine_structure_bias", return_value=side), patch(
                    "scripts.backtest_live_parity._passes_market_context_gate", return_value=True
                ):
                    blocked_wide = backtest_breakout_flow(
                        "BTCUSDc",
                        "B9",
                        "15min",
                        "1h",
                        "4h",
                        frames_bt,
                        stream_bt,
                        [],
                        t_wide["datetime"].iloc[-2],
                        lookback=20,
                        max_box_width_atr=4.20,
                        max_setup_e21_stretch_atr=2.40,
                        disp_mult=0.50,
                        max_chase=1.50,
                        london_ny_only=False,
                        align_setup=False,
                    )
                    self.assertEqual(len(blocked_wide), 0)
                    allowed_clean = backtest_breakout_flow(
                        "BTCUSDc",
                        "B9",
                        "15min",
                        "1h",
                        "4h",
                        {"15min": t_clean, "1h": s_clean, "4h": m_clean},
                        stream_bt,
                        [],
                        t_clean["datetime"].iloc[-2],
                        lookback=20,
                        max_box_width_atr=4.20,
                        max_setup_e21_stretch_atr=2.40,
                        disp_mult=0.50,
                        max_chase=1.50,
                        london_ny_only=False,
                        align_setup=False,
                    )
                    self.assertEqual(len(allowed_clean), 1)

    def test_x10_3m_9m_45m_align_setup_bias_symmetry_and_live_backtest_parity(self) -> None:
        from decimal import Decimal
        import tempfile
        from unittest.mock import MagicMock, patch
        from app.config import get_settings
        from app.experimental_flows import ExperimentalFlowRunner
        from app.paper_trading import Quote
        from app.smc_strategy import SMCZone
        from scripts.backtest_live_parity import SymbolPriceStream, backtest_ict_2022_flow

        by_id = {cfg.flow_id: cfg for cfg in DEFAULT_EXPERIMENTAL_FLOWS}
        x10_default = by_id["X10"]
        x4_default = by_id["X4"]
        self.assertEqual((x4_default.trigger_tf, x4_default.setup_tf, x4_default.macro_tf), ("5min", "1h", "4h"))
        self.assertFalse(x4_default.align_setup_bias)
        self.assertEqual((x10_default.trigger_tf, x10_default.setup_tf, x10_default.macro_tf), ("3min", "9min", "45min"))
        self.assertTrue(x10_default.align_setup_bias)

        with tempfile.TemporaryDirectory() as tmpdir:
            cfg = ExperimentalFlowRunner
            x10_cfg = type(x10_default)(
                **{**x10_default.__dict__, "db_path": str(Path(tmpdir) / "x10_iso.sqlite3"), "live_mode": False}
            )
            runner = cfg(x10_cfg, MagicMock(), get_settings())
            self.assertEqual(runner.required_timeframes(), {"3min", "9min", "45min", "1h", "4h"})

            t_ts = pd.date_range("2026-10-01 08:00", periods=45, freq="3min", tz="UTC")
            s_ts = pd.date_range("2026-10-01 04:00", periods=40, freq="9min", tz="UTC")
            m_ts = pd.date_range("2026-09-29 00:00", periods=40, freq="45min", tz="UTC")

            trig_df = pd.DataFrame({
                "datetime": t_ts,
                "open": [3650.0] * 45,
                "high": [3651.5] * 45,
                "low": [3648.5] * 45,
                "close": [3650.5] * 45,
                "volume": [100.0] * 45,
            })
            setup_df = pd.DataFrame({
                "datetime": s_ts,
                "open": [3650.0] * 40,
                "high": [3653.0] * 40,
                "low": [3647.0] * 40,
                "close": [3650.5] * 40,
                "volume": [200.0] * 40,
            })
            macro_df = pd.DataFrame({
                "datetime": m_ts,
                "open": [3650.0] * 40,
                "high": [3656.0] * 40,
                "low": [3644.0] * 40,
                "close": [3650.5] * 40,
                "volume": [500.0] * 40,
            })

            quote = Quote(
                symbol="XAUUSDc",
                bid=Decimal("3650.4"),
                ask=Decimal("3650.6"),
                time_msc=int((t_ts[-1] + pd.Timedelta(minutes=3)).timestamp() * 1000),
                cursor=0,
            )

            for side in ("buy", "sell"):
                opp_side = "sell" if side == "buy" else "buy"
                zone = SMCZone(
                    kind="ict_2022",
                    side=side,
                    lower=3649.8,
                    upper=3650.8,
                    formed_at=t_ts[-2],
                )
                runner._ict_2022_seen_zones.clear()
                runner._setup_bias = opp_side
                with patch("app.experimental_flows.find_ict_2022_zones", return_value=[zone]), patch.object(
                    runner, "_execute_entry", return_value=True
                ) as mock_exec:
                    runner._evaluate_ict_2022(
                        quote=quote,
                        trig_df=trig_df,
                        setup_df=setup_df,
                        macro_bias=side,
                        latest_ts=t_ts[-1],
                        allow_open=True,
                        use_live=False,
                        origin_tag="auto_x10",
                    )
                    self.assertEqual(mock_exec.call_count, 0)
                    self.assertIn("đồng thuận", runner._latest_status)

                runner._setup_bias = side
                with patch("app.experimental_flows.find_ict_2022_zones", return_value=[zone]), patch.object(
                    runner, "_execute_entry", return_value=True
                ) as mock_exec:
                    runner._evaluate_ict_2022(
                        quote=quote,
                        trig_df=trig_df,
                        setup_df=setup_df,
                        macro_bias=side,
                        latest_ts=t_ts[-1],
                        allow_open=True,
                        use_live=False,
                        origin_tag="auto_x10",
                    )
                    self.assertEqual(mock_exec.call_count, 1)

                frames_bt = {"3min": trig_df, "9min": setup_df, "45min": macro_df}
                stream_bt = SymbolPriceStream("XAUUSDc", frames_bt, t_ts[0], Path(tmpdir))

                def _bias_mismatch(df: pd.DataFrame, left: int = 3, _s: str = side, _o: str = opp_side) -> str:
                    if len(df) > 1 and (df["datetime"].iloc[1] - df["datetime"].iloc[0]) == pd.Timedelta(minutes=9):
                        return _o
                    return _s

                with patch("scripts.backtest_live_parity.determine_structure_bias", side_effect=_bias_mismatch), patch(
                    "scripts.backtest_live_parity.find_ict_2022_zones", return_value=[zone]
                ), patch("scripts.backtest_live_parity._passes_market_context_gate", return_value=True):
                    trs_blocked = backtest_ict_2022_flow(
                        "XAUUSDc",
                        "X10",
                        "3min",
                        "9min",
                        "45min",
                        frames_bt,
                        stream_bt,
                        [],
                        t_ts[-2],
                        swing_left=3,
                        align_setup=True,
                        london_ny_only=True,
                    )
                    self.assertEqual(len(trs_blocked), 0)

                with patch("scripts.backtest_live_parity.determine_structure_bias", return_value=side), patch(
                    "scripts.backtest_live_parity.find_ict_2022_zones", return_value=[zone]
                ), patch("scripts.backtest_live_parity._passes_market_context_gate", return_value=True):
                    trs_allowed = backtest_ict_2022_flow(
                        "XAUUSDc",
                        "X10",
                        "3min",
                        "9min",
                        "45min",
                        frames_bt,
                        stream_bt,
                        [],
                        t_ts[-2],
                        swing_left=3,
                        align_setup=True,
                        london_ny_only=True,
                    )
                    self.assertEqual(len(trs_allowed), 1)
                    self.assertEqual(trs_allowed[0].side, side)


if __name__ == "__main__":
    unittest.main()

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from decimal import Decimal
from types import SimpleNamespace
import unittest

import numpy as np
import pandas as pd

from app.configs.symbol_specs import resolve_canonical_symbol
from app.experimental_flows import (
    ExperimentalFlowConfig,
    ExperimentalFlowRunner,
    check_late_session_setup_e21_exhaustion,
    evaluate_range_mean_reversion_signal,
    in_session_window,
)
from app.indicators import resample_ticks, rolling_percentile
from app.paper_trading import PaperTradingError
from app.sl_drift import compute_rolling_sl_drift
from app.smc_auto import SMCAutoEngine
from app.smc_risk import (
    check_break_even_trigger,
    check_defensive_profit_lock,
    check_momentum_tp_extension,
    compute_open_portfolio_risk,
)
from app.smc_strategy import (
    LiquidityPool,
    SMCZone,
    check_silver_bullet_killzone,
    check_smart_antitrap_shield,
    find_fvgs,
    find_institutional_pois,
    find_liquidity_pools,
    find_order_blocks,
)
from scripts.backtest_live_parity import _compute_live_sl_tp
from scripts.portfolio_replay import replay_portfolio


def _make_ohlc(
    rows: list[tuple[float, float, float, float]],
    *,
    start: datetime | None = None,
    step_minutes: int = 15,
) -> pd.DataFrame:
    base = start or datetime(2026, 3, 2, 8, 0, tzinfo=timezone.utc)
    data = []
    for idx, (o, h, l, c) in enumerate(rows):
        data.append(
            {
                "datetime": pd.Timestamp(base + timedelta(minutes=step_minutes * idx)),
                "open": o,
                "high": h,
                "low": l,
                "close": c,
            }
        )
    return pd.DataFrame(data)


def _make_steady_bars(n: int = 40, base: float = 2900.0, step: float = 1.0, spread: float = 2.0) -> pd.DataFrame:
    rows = []
    px = base
    for i in range(n):
        o = px
        c = px + step * (1 if i % 2 == 0 else -0.5)
        h = max(o, c) + spread
        l = min(o, c) - spread
        rows.append((o, h, l, c))
        px = c
    return _make_ohlc(rows)


class TestWave6SmcStrategyFixes(unittest.TestCase):
    def test_find_order_blocks_ignores_nan_close_bos(self) -> None:
        rows = [
            (100.0, 102.0, 99.0, 101.0),
            (101.0, 103.0, 100.0, 102.0),
            (102.0, 106.0, 101.0, 104.0),
            (104.0, 105.0, 100.0, 101.0),
            (101.0, 102.0, 99.5, 100.0),
            (100.0, 101.0, 98.5, 99.0),
            (99.0, 102.0, 98.0, float("nan")),
        ]
        df = _make_ohlc(rows)
        self.assertEqual(find_order_blocks(df, "buy", left=2, right=2), [])
        self.assertEqual(find_order_blocks(df, "sell", left=2, right=2), [])

    def test_find_order_blocks_ignores_nonfinite_source_bounds(self) -> None:
        rows = [
            (100.0, 102.0, 99.0, 101.0),
            (101.0, 103.0, 100.0, 102.0),
            (102.0, 106.0, 101.0, 104.0),
            (104.0, 105.0, 100.0, 101.0),
            (101.0, 102.0, 99.5, 100.0),
            (101.0, float("inf"), 98.5, 99.0),
            (99.5, 109.0, 99.0, 108.0),
        ]
        df = _make_ohlc(rows)
        self.assertEqual(find_order_blocks(df, "buy", left=2, right=2), [])

    def test_find_institutional_pois_ignores_nan_close_and_nan_dr(self) -> None:
        rows = [
            (100.0, 102.0, 99.0, 101.0),
            (101.0, 103.0, 100.0, 102.0),
            (102.0, 106.0, 101.0, 104.0),
            (104.0, 105.0, 100.0, 101.0),
            (101.0, 102.0, 99.5, 100.0),
            (100.0, 101.0, 98.5, 99.0),
            (99.0, 102.0, 98.0, float("nan")),
            (100.0, 101.0, 99.0, 100.5),
        ]
        df = _make_ohlc(rows)
        pois = find_institutional_pois(df, "buy", left=2, strong_ob_only=False)
        ob_pois = [p for p in pois if p.zone.kind == "order_block"]
        self.assertEqual(ob_pois, [])

        all_nan = _make_ohlc([(float("nan"), float("nan"), float("nan"), float("nan"))] * 10)
        self.assertEqual(find_institutional_pois(all_nan, "buy", left=2), [])

    def test_find_fvgs_skips_infinite_bounds(self) -> None:
        rows = [
            (100.0, 101.0, 99.0, 100.5),
            (100.5, 105.0, 100.0, 104.0),
            (104.0, float("inf"), float("inf"), 105.0),
        ]
        df = _make_ohlc(rows)
        self.assertEqual(find_fvgs(df, "buy"), [])

    def test_check_silver_bullet_killzone_handles_nat_and_none(self) -> None:
        self.assertEqual(check_silver_bullet_killzone(pd.NaT), (None, 0))
        self.assertEqual(check_silver_bullet_killzone(None), (None, 0))
        kz, day_id = check_silver_bullet_killzone(pd.Timestamp("2026-03-02 15:15:00+00:00"))
        self.assertEqual(kz, "NY_AM")
        self.assertEqual(day_id, 20260302)

    def test_find_liquidity_pools_skips_nonfinite_external_pools(self) -> None:
        df = _make_steady_bars(30)
        ext = [
            LiquidityPool(kind="pdh", price=float("nan"), side="sell"),
            LiquidityPool(kind="pdl", price=float("inf"), side="buy"),
            LiquidityPool(kind="pwh", price=-5.0, side="sell"),
            LiquidityPool(kind="pdh", price=3500.0, side="sell"),
        ]
        pools = find_liquidity_pools(df, external_pools=ext)
        prices = [p.price for p in pools]
        self.assertTrue(all(np.isfinite(px) and px > 0 for px in prices))
        self.assertIn(3500.0, prices)

    def test_check_smart_antitrap_shield_handles_nat_and_nonfinite_stop(self) -> None:
        df = _make_steady_bars(20)
        code, reason = check_smart_antitrap_shield(
            "BTCUSDc",
            "buy",
            "L1",
            df,
            confirm_time=pd.NaT,
            has_mss=False,
            active_zone=SMCZone(lower=2890.0, upper=2900.0, side="buy", kind="fvg", formed_at=df["datetime"].iloc[-2]),
            setup_frame=df,
            planned_stop=float("nan"),
        )
        self.assertIsNone(code)
        self.assertIsNone(reason)


class TestWave6SmcRiskFixes(unittest.TestCase):
    def test_check_break_even_rejects_nan_or_negative_offset(self) -> None:
        with self.assertRaises(PaperTradingError):
            check_break_even_trigger(
                "buy",
                Decimal("100"),
                Decimal("90"),
                Decimal("120"),
                offset=Decimal("NaN"),
            )
        with self.assertRaises(PaperTradingError):
            check_break_even_trigger(
                "sell",
                Decimal("100"),
                Decimal("110"),
                Decimal("80"),
                offset=Decimal("-1"),
            )
        ok, new_sl = check_break_even_trigger(
            "buy",
            Decimal("100"),
            Decimal("90"),
            Decimal("115"),
            offset=Decimal("1"),
        )
        self.assertTrue(ok)
        self.assertEqual(new_sl, Decimal("101"))

    def test_momentum_tp_extension_and_defensive_lock_reject_nan_inf(self) -> None:
        df = _make_steady_bars(25, base=100.0, step=1.0, spread=0.5)
        for bad in (Decimal("NaN"), Decimal("Infinity"), Decimal("-Infinity")):
            ok, sl, tp, _ = check_momentum_tp_extension(
                "buy",
                bad,
                Decimal("90"),
                Decimal("120"),
                Decimal("119"),
                df,
            )
            self.assertFalse(ok)
            self.assertIsNone(sl)
            self.assertIsNone(tp)

            ok2, sl2, _ = check_defensive_profit_lock(
                "sell",
                Decimal("100"),
                Decimal("110"),
                Decimal("80"),
                bad,
                df,
            )
            self.assertFalse(ok2)
            self.assertIsNone(sl2)

        ok_inf, sl_inf, tp_inf, _ = check_momentum_tp_extension(
            "buy",
            Decimal("100"),
            Decimal("90"),
            Decimal("120"),
            Decimal("118"),
            df,
            initial_risk=Decimal("Infinity"),
        )
        if ok_inf:
            self.assertTrue(sl_inf is not None and sl_inf.is_finite())
            self.assertTrue(tp_inf is not None and tp_inf.is_finite())

    def test_compute_open_portfolio_risk_jpy_fallback_and_bad_spec(self) -> None:
        def _boom_resolver(_ccy: str, _msc: object) -> Decimal:
            raise RuntimeError("FX feed down")

        pos_jpy = {
            "symbol": "USDJPYc",
            "side": "buy",
            "volume": "0.10",
            "entry_price": "150.000",
            "stop_loss": "149.850",
        }
        res = compute_open_portfolio_risk(
            [pos_jpy],
            equity_usd=Decimal("100"),
            profit_to_usd_resolver=_boom_resolver,
        )
        self.assertEqual(res["at_risk_positions_count"], 1)
        self.assertAlmostEqual(res["at_risk_usd"], 0.1, places=2)

        res_bad_spec = compute_open_portfolio_risk(
            [pos_jpy],
            equity_usd=Decimal("100"),
            spec_resolver=lambda _s: {"contract_size": "not_a_number", "currency_profit": "JPY"},
        )
        self.assertEqual(res_bad_spec["at_risk_positions_count"], 0)
        self.assertEqual(res_bad_spec["at_risk_usd"], 0.0)


class TestWave6SlDriftAndIndicatorsFixes(unittest.TestCase):
    def test_sl_drift_skips_nan_outcome_rows(self) -> None:
        base_dt = datetime(2026, 3, 1, 10, 0, tzinfo=timezone.utc)
        rows = []
        for i in range(8):
            rows.append(
                {
                    "entry_utc": (base_dt + timedelta(days=i // 2, hours=i % 2)).isoformat(),
                    "outcome": "SL" if i % 2 == 0 else "TP",
                }
            )
        rows.append({"entry_utc": (base_dt + timedelta(days=5)).isoformat(), "outcome": float("nan")})
        rows.append({"entry_utc": (base_dt + timedelta(days=5, hours=1)).isoformat(), "outcome": "NaN"})
        rows.append({"entry_utc": (base_dt + timedelta(days=5, hours=2)).isoformat(), "outcome": "None"})
        res = compute_rolling_sl_drift(pd.DataFrame(rows), min_trades=8, min_active_days=4)
        self.assertEqual(res["n"], 8)
        self.assertEqual(res["sl_cnt"], 4)

    def test_rolling_percentile_nan_and_resample_ticks_inf_volume(self) -> None:
        s = pd.Series([1.0, 2.0, 3.0, 4.0])
        self.assertEqual(rolling_percentile(s, float("nan")), 0.0)
        self.assertEqual(rolling_percentile(s, float("inf")), 0.0)
        self.assertAlmostEqual(rolling_percentile(s, 0.5), 2.5, places=6)

        ticks = pd.DataFrame(
            {
                "time_msc": [1700000000000, 1700000010000],
                "bid": [100.0, 101.0],
                "ask": [100.2, 101.2],
                "volume": [1.0, float("inf")],
                "volume_real": [float("-inf"), 2.0],
            }
        )
        bars = resample_ticks(ticks, "1min")
        self.assertEqual(len(bars), 1)
        self.assertTrue(np.isfinite(float(bars["volume"].iloc[0])))
        self.assertTrue(np.isfinite(float(bars["volume_real"].iloc[0])))

    def test_resolve_canonical_symbol_handles_none(self) -> None:
        self.assertEqual(resolve_canonical_symbol(None), "")
        self.assertEqual(resolve_canonical_symbol("gold"), "XAUUSDc")


class TestWave6ExperimentalAndParityFixes(unittest.TestCase):
    def test_late_session_exhaustion_normalizes_tz_and_guards_nan(self) -> None:
        df = _make_steady_bars(30, base=2900.0, step=0.5, spread=1.0)
        self.assertEqual(
            check_late_session_setup_e21_exhaustion(df, 2910.0, "buy", pd.NaT, 16, 1.5),
            (False, None),
        )
        self.assertEqual(
            check_late_session_setup_e21_exhaustion(
                df,
                float("nan"),
                "buy",
                pd.Timestamp("2026-03-02 18:00:00+00:00"),
                16,
                1.5,
            ),
            (False, None),
        )
        vn_early_utc = pd.Timestamp("2026-03-02 18:00:00+07:00")
        blocked, stretch = check_late_session_setup_e21_exhaustion(
            df,
            2999.0,
            "buy",
            vn_early_utc,
            16,
            1.5,
        )
        self.assertFalse(blocked)
        self.assertIsNone(stretch)

    def test_in_session_window_normalizes_hour_mod_24(self) -> None:
        self.assertTrue(in_session_window(24, london_ny_only=False, session_start_utc=0, session_end_utc=6))
        self.assertFalse(in_session_window(24, london_ny_only=True))

    def test_evaluate_range_mean_reversion_rejects_nan_ohlc(self) -> None:
        df = _make_steady_bars(40, base=2900.0, step=0.1, spread=1.0)
        df.loc[df.index[-1], "low"] = float("nan")
        side, zone, _ = evaluate_range_mean_reversion_signal(
            trig_df=df,
            setup_df=_make_steady_bars(40, base=2900.0, step=0.1, spread=1.0),
            macro_df=_make_steady_bars(40, base=2900.0, step=0.1, spread=1.0),
        )
        self.assertIsNone(side)
        self.assertIsNone(zone)

    def test_compute_sl_tp_parity_on_short_and_nan_inputs(self) -> None:
        cfg = ExperimentalFlowConfig(flow_id="X1", name="Test", poi_kind="smc_poi_stack", symbol="XAUUSDc")
        runner = ExperimentalFlowRunner.__new__(ExperimentalFlowRunner)
        runner.config = cfg
        runner._latest_status = ""

        short_df = _make_steady_bars(5, base=2900.0)
        z_ok = SMCZone(lower=2895.0, upper=2905.0, side="buy", kind="order_block", formed_at=short_df["datetime"].iloc[-1])
        self.assertIsNone(runner._compute_sl_tp("buy", Decimal("2902"), z_ok, short_df))
        self.assertIsNone(
            _compute_live_sl_tp(
                "XAUUSDc",
                "X1",
                "buy",
                2902.0,
                z_ok,
                short_df,
                short_df,
                short_df,
                trig_tf="5min",
                setup_tf="1h",
                macro_tf="4h",
                swing_left=2,
                buf_mult=0.7,
                primary_rr=1.6,
            )
        )

        good_df = _make_steady_bars(25, base=2900.0)
        z_nan = SMCZone(lower=float("nan"), upper=2905.0, side="buy", kind="order_block", formed_at=good_df["datetime"].iloc[-1])
        self.assertIsNone(runner._compute_sl_tp("buy", Decimal("2902"), z_nan, good_df))
        self.assertIsNone(
            _compute_live_sl_tp(
                "XAUUSDc",
                "X1",
                "buy",
                2902.0,
                z_nan,
                good_df,
                good_df,
                good_df,
                trig_tf="5min",
                setup_tf="1h",
                macro_tf="4h",
                swing_left=2,
                buf_mult=0.7,
                primary_rr=1.6,
            )
        )

    def test_portfolio_replay_handles_bad_timestamps_and_nan_daily_stop(self) -> None:
        t_bad = SimpleNamespace(
            symbol="XAUUSDc",
            flow_id="X1",
            entry_utc="not-a-timestamp",
            exit_utc="not-a-timestamp",
            side="buy",
            outcome="SL",
            r_mult=-1.0,
            tick_exact=True,
        )
        t_sl1 = SimpleNamespace(
            symbol="XAUUSDc",
            flow_id="X1",
            entry_utc="2026-03-02T08:00:00Z",
            exit_utc="2026-03-02T08:30:00Z",
            side="buy",
            outcome="SL",
            r_mult=-3.0,
            tick_exact=True,
        )
        t_sl2 = SimpleNamespace(
            symbol="XAUUSDc",
            flow_id="X1",
            entry_utc="2026-03-02T09:00:00Z",
            exit_utc="2026-03-02T09:30:00Z",
            side="buy",
            outcome="TP",
            r_mult=1.5,
            tick_exact=True,
        )
        res = replay_portfolio([t_bad, t_sl1, t_sl2], flow_daily_stop_r=float("nan"))
        self.assertEqual(len(res.accepted), 1)
        self.assertEqual(len(res.rejected), 1)
        self.assertEqual(res.rejected[0][1], "flow_daily_stop")

    def test_smc_auto_stop_price_rejects_inf_atr_and_nan_zone(self) -> None:
        stub = SimpleNamespace(
            symbol="XAUUSDc",
            _trigger_tf="5min",
            _l2_trigger_tf="15min",
            _buffer_atr_mult=0.7,
            _l2_buffer_atr_mult=0.55,
            _swing_left=2,
            _l2_swing_left=4,
            _flow_sl_tp_overrides=lambda _is_l2: {},
        )
        df = _make_steady_bars(20, base=2900.0)
        z_ok = SMCZone(lower=2895.0, upper=2905.0, side="buy", kind="order_block", formed_at=df["datetime"].iloc[-1])
        with self.assertRaises(ValueError):
            SMCAutoEngine._raw_structural_stop(stub, z_ok, df, atr_val=float("inf"))
        with self.assertRaises(ValueError):
            SMCAutoEngine._stop_price(stub, z_ok, df, entry=Decimal("2902"), atr_val=float("inf"))
        z_nan = SMCZone(lower=float("nan"), upper=2905.0, side="buy", kind="order_block", formed_at=df["datetime"].iloc[-1])
        with self.assertRaises(ValueError):
            SMCAutoEngine._raw_structural_stop(stub, z_nan, df, atr_val=5.0)
        with self.assertRaises(ValueError):
            SMCAutoEngine._stop_price(stub, z_nan, df, entry=Decimal("2902"), atr_val=5.0)


if __name__ == "__main__":
    unittest.main()

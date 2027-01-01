from __future__ import annotations

from decimal import Decimal
import math
from pathlib import Path
import tempfile
from types import SimpleNamespace
import unittest

import numpy as np
import pandas as pd

from app import liquidity_context
from app.smc_data_quality import filter_strategy_bars
from app.smc_strategy import (
    LiquidityPool,
    _classify_trend_phase,
    TrendOrigin,
    check_smart_antitrap_shield,
)
from app.vector_core.market_tensor import load_tick_arrays
from app.vector_core.trade_ledger import (
    CanonicalTradeLedger,
    compute_vector_sl_drift_from_arrays,
)
from scripts.backtest_live_parity import _scan_broken_liq_pools_fast
from scripts.portfolio_replay import replay_portfolio


def _make_ohlcv_df(n: int, *, start: str = "2026-06-01T00:00:00Z", freq: str = "15min", base: float = 100.0) -> pd.DataFrame:
    dts = pd.date_range(start, periods=n, freq=freq, tz="UTC")
    closes = np.full(n, base, dtype=np.float64)
    opens = closes - 0.1
    highs = closes + 0.5
    lows = closes - 0.5
    return pd.DataFrame(
        {
            "datetime": dts,
            "open": opens,
            "high": highs,
            "low": lows,
            "close": closes,
            "volume": np.full(n, 100.0, dtype=np.float64),
        }
    )


class Wave4CoreParityFixesTests(unittest.TestCase):
    def test_scan_broken_liq_pools_fast_includes_newly_confirmed_swing_at_i_minus_left(self) -> None:
        swing_left = 2
        n_t = 60
        t_df = _make_ohlcv_df(n_t, start="2026-06-01T00:00:00Z", freq="15min", base=100.0)
        t_df["open"] = 100.0
        t_df["high"] = 100.4
        t_df["low"] = 99.6
        t_df["close"] = 100.0

        t_df.loc[30, ["open", "high", "low", "close"]] = [100.0, 102.0, 99.8, 100.5]
        target_i = 55
        second_sw = target_i - swing_left
        t_df.loc[second_sw, ["open", "high", "low", "close"]] = [100.0, 102.02, 99.8, 100.5]
        t_df.loc[target_i - 1, ["open", "high", "low", "close"]] = [100.2, 101.2, 100.0, 101.0]
        t_df.loc[target_i, ["open", "high", "low", "close"]] = [101.0, 104.0, 100.9, 103.5]

        s_df = _make_ohlcv_df(40, start="2026-05-30T00:00:00Z", freq="1h", base=90.0)
        m_df = _make_ohlcv_df(40, start="2026-05-25T00:00:00Z", freq="4h", base=90.0)
        t_cls = pd.to_datetime(t_df["datetime"], utc=True) + pd.Timedelta(minutes=15)
        s_cls = (pd.to_datetime(s_df["datetime"], utc=True) + pd.Timedelta(hours=1)).tolist()
        m_cls = (pd.to_datetime(m_df["datetime"], utc=True) + pd.Timedelta(hours=4)).tolist()
        t_atr = np.full(n_t, 1.0, dtype=np.float64)

        orig_ext = liquidity_context.get_external_liquidity_pools
        liquidity_context.get_external_liquidity_pools = lambda *a, **kw: []
        try:
            info = _scan_broken_liq_pools_fast(
                "XAUUSDc",
                t_df,
                s_df,
                m_df,
                t_cls,
                s_cls,
                m_cls,
                t_atr,
                target_i,
                swing_left=swing_left,
                eqh_tol=0.12,
                exclude_htf_swing=True,
                min_disp_prefilter=0.5,
            )
        finally:
            liquidity_context.get_external_liquidity_pools = orig_ext

        self.assertIn(target_i, info)
        broken_buy = [b for b in info[target_i]["broken"] if b[1] == "buy"]
        self.assertTrue(len(broken_buy) >= 1)

    def test_scan_broken_liq_pools_fast_sell_symmetry_at_i_minus_left(self) -> None:
        swing_left = 2
        n_t = 60
        t_df = _make_ohlcv_df(n_t, start="2026-06-01T00:00:00Z", freq="15min", base=100.0)
        t_df["open"] = 100.0
        t_df["high"] = 100.4
        t_df["low"] = 99.6
        t_df["close"] = 100.0

        t_df.loc[30, ["open", "high", "low", "close"]] = [100.0, 100.2, 98.0, 99.5]
        target_i = 55
        second_sw = target_i - swing_left
        t_df.loc[second_sw, ["open", "high", "low", "close"]] = [100.0, 100.2, 97.98, 99.5]
        t_df.loc[target_i - 1, ["open", "high", "low", "close"]] = [99.8, 100.0, 98.8, 99.0]
        t_df.loc[target_i, ["open", "high", "low", "close"]] = [99.0, 99.1, 96.0, 96.5]

        s_df = _make_ohlcv_df(40, start="2026-05-30T00:00:00Z", freq="1h", base=110.0)
        m_df = _make_ohlcv_df(40, start="2026-05-25T00:00:00Z", freq="4h", base=110.0)
        t_cls = pd.to_datetime(t_df["datetime"], utc=True) + pd.Timedelta(minutes=15)
        s_cls = (pd.to_datetime(s_df["datetime"], utc=True) + pd.Timedelta(hours=1)).tolist()
        m_cls = (pd.to_datetime(m_df["datetime"], utc=True) + pd.Timedelta(hours=4)).tolist()
        t_atr = np.full(n_t, 1.0, dtype=np.float64)

        orig_ext = liquidity_context.get_external_liquidity_pools
        liquidity_context.get_external_liquidity_pools = lambda *a, **kw: []
        try:
            info = _scan_broken_liq_pools_fast(
                "XAUUSDc",
                t_df,
                s_df,
                m_df,
                t_cls,
                s_cls,
                m_cls,
                t_atr,
                target_i,
                swing_left=swing_left,
                eqh_tol=0.12,
                exclude_htf_swing=True,
                min_disp_prefilter=0.5,
            )
        finally:
            liquidity_context.get_external_liquidity_pools = orig_ext

        self.assertIn(target_i, info)
        broken_sell = [b for b in info[target_i]["broken"] if b[1] == "sell"]
        self.assertTrue(len(broken_sell) >= 1)

    def test_liquidity_context_nan_inf_guards(self) -> None:
        bad_pools = [
            LiquidityPool(kind="pmh", price=float("nan"), side="sell", formed_at=None, score=4.0, tier="major", name="NaN PMH"),
            LiquidityPool(kind="pmh", price=float("inf"), side="sell", formed_at=None, score=4.0, tier="major", name="Inf PMH"),
            LiquidityPool(kind="pdh", price=-5.0, side="sell", formed_at=None, score=3.0, tier="major", name="Neg PDH"),
            LiquidityPool(kind="pdh", price=105.0, side="sell", formed_at=None, score=3.0, tier="major", name="Valid PDH"),
        ]
        tp_adj = liquidity_context.adjust_tp_for_htf_barriers(
            "XAUUSDc",
            "buy",
            Decimal("100.00"),
            Decimal("106.00"),
            1.0,
            min_reward=Decimal("1.00"),
            external_pools=bad_pools,
        )
        self.assertEqual(tp_adj, Decimal("104.85"))

        wall_msg = liquidity_context.check_htf_wall_room_gate(
            "XAUUSDc",
            "buy",
            Decimal("100.00"),
            Decimal("2.00"),
            external_pools=bad_pools,
        )
        self.assertIsNone(wall_msg)

        df = _make_ohlcv_df(30, base=100.0)
        res_ok = liquidity_context.select_tiered_clear_path_dol_target(
            symbol="XAUUSDc",
            poi_kind="order_block",
            side="buy",
            entry=100.0,
            risk=2.0,
            primary_rr=1.6,
            trig_df=df,
            setup_df=None,
            active_pools=bad_pools,
            cur_atr=1.0,
        )
        self.assertIsNone(res_ok.rejected_gate)
        self.assertIsNotNone(res_ok.target)

        df_nan = df.copy()
        df_nan.loc[df_nan.index[-1], "high"] = float("nan")
        res_nan = liquidity_context.select_tiered_clear_path_dol_target(
            symbol="XAUUSDc",
            poi_kind="order_block",
            side="buy",
            entry=100.0,
            risk=2.0,
            primary_rr=1.6,
            trig_df=df_nan,
            setup_df=None,
            active_pools=bad_pools,
            cur_atr=1.0,
        )
        self.assertEqual(res_nan.rejected_gate, "invalid_last_bar")
        self.assertIsNone(res_nan.target)

    def test_load_tick_arrays_filters_inf_values(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            sym_dir = Path(td) / "XAUUSDC"
            sym_dir.mkdir(parents=True, exist_ok=True)
            df = pd.DataFrame(
                {
                    "time_msc": [1_700_000_001_000.0, float("inf"), 1_700_000_002_000.0, float("nan")],
                    "bid": [2500.0, 2501.0, float("inf"), 2502.0],
                    "ask": [2500.2, 2501.2, 2502.2, 2502.4],
                }
            )
            df.to_parquet(sym_dir / "20260601.parquet", index=False)
            t_msc, bid, ask = load_tick_arrays(td, "XAUUSDc")
            self.assertEqual(t_msc.tolist(), [1_700_000_001_000])
            self.assertEqual(bid.tolist(), [2500.0])
            self.assertEqual(ask.tolist(), [2500.2])

    def test_vector_sl_drift_length_mismatch_and_flag_normalization(self) -> None:
        with self.assertRaises(ValueError):
            compute_vector_sl_drift_from_arrays(
                np.array([1_700_000_000_000, 1_700_086_400_000], dtype=np.int64),
                np.array([1], dtype=np.int64),
            )
        base_ms = 1_700_000_000_000
        ts = np.array([base_ms + i * 86_400_000 for i in range(4)], dtype=np.int64)
        res = compute_vector_sl_drift_from_arrays(ts, np.array([5, 0, -2, float("nan")]))
        self.assertEqual(res["n"], 4)
        self.assertEqual(res["sl_cnt"], 1)
        self.assertEqual(res["overall_sl_pct"], 25.0)

    def test_canonical_trade_ledger_sanitizes_inf(self) -> None:
        df = pd.DataFrame(
            [
                {
                    "flow_id": "X1",
                    "symbol": "XAUUSDc",
                    "side": "buy",
                    "entry_utc": "2026-06-01T10:00:00Z",
                    "exit_utc": "2026-06-01T11:00:00Z",
                    "entry": float("inf"),
                    "sl": float("-inf"),
                    "tp": float("nan"),
                    "risk": float("inf"),
                    "r_mult": float("inf"),
                    "outcome": "TP",
                }
            ]
        )
        ledger = CanonicalTradeLedger.from_dataframe(df)
        self.assertTrue(np.all(np.isfinite(ledger.entry)))
        self.assertTrue(np.all(np.isfinite(ledger.sl)))
        self.assertTrue(np.all(np.isfinite(ledger.r_mult)))
        self.assertEqual(float(ledger.r_mult[0]), 0.0)

    def test_portfolio_replay_handles_none_and_non_numeric_r_mult(self) -> None:
        trades = [
            SimpleNamespace(
                symbol="XAUUSDc",
                flow_id="X1",
                side="buy",
                entry_utc="2026-06-01T08:00:00Z",
                exit_utc="2026-06-01T09:00:00Z",
                outcome="SL",
                r_mult=None,
                tick_exact=True,
            ),
            SimpleNamespace(
                symbol="BTCUSDc",
                flow_id="B1",
                side="sell",
                entry_utc="2026-06-01T10:00:00Z",
                exit_utc="2026-06-01T11:00:00Z",
                outcome="",
                r_mult="bad_val",
                tick_exact=True,
            ),
            SimpleNamespace(
                symbol="XAUUSDc",
                flow_id="X1",
                side="buy",
                entry_utc="2026-06-01T12:00:00Z",
                exit_utc="2026-06-01T13:00:00Z",
                outcome="TP",
                r_mult=1.5,
                tick_exact=True,
            ),
        ]
        res = replay_portfolio(trades, start_equity=1000.0, risk_fraction=0.02, btc_sl_cooldown_hours=2.0)
        self.assertEqual(len(res.accepted), 3)
        self.assertAlmostEqual(res.net_r_accepted, 1.5, places=6)
        self.assertTrue(math.isfinite(res.final_equity))

    def test_antitrap_shield_and_trend_phase_nan_guards(self) -> None:
        df = _make_ohlcv_df(40, base=100.0)
        df.loc[df.index[-1], "close"] = float("nan")
        code, reason = check_smart_antitrap_shield(
            "XAUUSDc",
            "buy",
            "L1",
            df,
            atr_val=1.0,
        )
        self.assertIsNone(code)
        self.assertIsNone(reason)

        df_m = _make_ohlcv_df(40, base=100.0)
        df_m.loc[df_m.index[-5], "high"] = float("nan")
        origin = TrendOrigin(
            bias="buy",
            origin_price=95.0,
            origin_time=pd.Timestamp("2026-06-01T00:00:00Z"),
            origin_bar_idx=5,
            choch_bar_idx=10,
            leg_count=2,
            dist_from_origin_atr=1.0,
            origin_swept=False,
            provisional=False,
        )
        phase, stretch, has_div = _classify_trend_phase(df_m, "buy", origin, None, 100.0)
        self.assertIn(phase, ("INITIATION", "EXPANSION", "ACCUMULATION_COMPRESSION", "EXHAUSTION_DISTRIBUTION"))
        self.assertFalse(has_div)
        self.assertTrue(math.isfinite(stretch))

    def test_filter_strategy_bars_still_works_after_cleanup(self) -> None:
        df = _make_ohlcv_df(12, freq="15min", base=100.0)
        q = filter_strategy_bars(df, "15min")
        self.assertTrue(q.ready)
        self.assertEqual(len(q.frame), 12)


if __name__ == "__main__":
    unittest.main()

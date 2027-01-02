from __future__ import annotations

from dataclasses import asdict, replace
from datetime import datetime, timezone
from decimal import Decimal
import json
import math
from pathlib import Path
import tempfile
import threading
from types import SimpleNamespace
import unittest
from unittest.mock import MagicMock, patch

import numpy as np
import pandas as pd

from app.config import Settings
from app.experimental_flows import (
    DEFAULT_EXPERIMENTAL_FLOWS,
    ExperimentalFlowRunner,
    _DB_FLOW_OVERRIDES_LAST_GOOD,
    _LEGACY_JSON_LAST_GOOD,
)
from app.indicators import atr, ema, fractals, rsi, wilder_rsi
from app.liquidity import (
    ReversalSignal,
    Zone,
    _impulse_zones,
    _reaction_flags,
    build_snapshot,
)
from app.liquidity_context import merge_preserving_manual_plan
from app.paper_trading import Quote
from app.smc_risk import check_momentum_tp_extension
from app.smc_strategy import (
    LiquidityPool,
    SMCZone,
    _classify_trend_phase,
    _detect_accumulation_box_on_frame,
    _detect_trend_origin,
    _safe_fallback_atr,
    check_smart_antitrap_shield,
    find_institutional_pois,
    find_silver_bullet_zones,
    has_mss_displacement,
    is_in_dead_rollover,
)
from app.vector_core import (
    MmapBundle,
    batch_compute_trade_excursions,
    compute_session_masks,
    load_merged_symbol_frames,
    load_merged_symbol_tensors,
)
import scripts.backtest_live_parity as blp
from scripts.build_daily_liquidity_map import _cluster_key_levels
from scripts.portfolio_replay import replay_portfolio


def _make_ohlcv(
    n: int,
    *,
    start: str = "2026-06-15 08:00:00",
    freq: str = "5min",
    base: float = 2000.0,
    step: float = 0.5,
    span: float = 2.0,
) -> pd.DataFrame:
    ts = pd.date_range(start=start, periods=n, freq=freq, tz="UTC")
    opens = np.array([base + i * step for i in range(n)], dtype=float)
    closes = opens + (step * 0.6 if step != 0 else 0.4)
    highs = np.maximum(opens, closes) + span * 0.5
    lows = np.minimum(opens, closes) - span * 0.5
    return pd.DataFrame(
        {
            "datetime": ts,
            "open": opens,
            "high": highs,
            "low": lows,
            "close": closes,
            "volume": np.full(n, 100.0),
        }
    )


def _mirror_ohlcv(df: pd.DataFrame, pivot: float = 4000.0) -> pd.DataFrame:
    out = df.copy()
    out["open"] = pivot - df["open"]
    out["close"] = pivot - df["close"]
    out["high"] = pivot - df["low"]
    out["low"] = pivot - df["high"]
    return out


class IndicatorsWaveAlphaTests(unittest.TestCase):
    def test_fractals_negative_window_and_short_frames(self) -> None:
        df = _make_ohlcv(4)
        with self.assertRaises(ValueError):
            fractals(df, window=-1)

        short_res = fractals(df, window=2)
        self.assertEqual(list(short_res.columns), ["fractal_high", "fractal_low"])
        self.assertEqual(len(short_res), 4)
        self.assertFalse(bool(short_res["fractal_high"].any()))
        self.assertFalse(bool(short_res["fractal_low"].any()))

        empty_df = df.iloc[0:0].copy()
        empty_res = fractals(empty_df, window=2)
        self.assertTrue(empty_res.empty)

        w0_res = fractals(df, window=0)
        self.assertTrue(bool(w0_res["fractal_high"].all()))
        self.assertTrue(bool(w0_res["fractal_low"].all()))

    def test_indicator_non_positive_periods_never_crash(self) -> None:
        df = _make_ohlcv(12)
        s = df["close"]
        for bad_p in (0, -3):
            pd.testing.assert_series_equal(ema(s, bad_p), ema(s, 1))
            pd.testing.assert_series_equal(atr(df, bad_p), atr(df, 1))
            pd.testing.assert_series_equal(rsi(s, bad_p), rsi(s, 1))
            pd.testing.assert_series_equal(wilder_rsi(s, bad_p), wilder_rsi(s, 1))


class LiquidityAndContextWaveAlphaTests(unittest.TestCase):
    def test_reaction_flags_mixed_timezones_missing_datetime_and_nan_atr(self) -> None:
        df = _make_ohlcv(10)
        df["atr"] = np.nan
        df.loc[df.index[-1], ["open", "low", "high", "close"]] = [2004.0, 2001.0, 2004.5, 2004.4]
        settings = Settings(_env_file=None)
        px_low = float(df["low"].iloc[-1])
        px_high = float(df["high"].iloc[-1])
        sig_naive = ReversalSignal(
            timeframe="5min",
            time=datetime(2026, 6, 15, 8, 35),
            price=px_low,
            direction="buy",
            pattern="pinbar",
            note="pinbar test",
        )
        sig_aware = ReversalSignal(
            timeframe="5min",
            time=datetime(2026, 6, 15, 8, 40, tzinfo=timezone.utc),
            price=px_low,
            direction="buy",
            pattern="engulfing",
            note="engulfing test",
        )
        zone = Zone(
            lower=px_low - 0.5,
            upper=px_high + 0.5,
            kind="orderblock",
            bias="buy",
            timeframe="5min",
        )
        flags, r_info = _reaction_flags(
            df,
            [zone],
            settings,
            timeframe="5min",
            last_reversals=[sig_naive, sig_aware],
        )
        self.assertIsNotNone(r_info)
        self.assertTrue(flags["wick_touch"])
        self.assertTrue(flags["reversal_signal"])

        df_no_dt = df.drop(columns=["datetime"])
        flags_no_dt, r_info_no_dt = _reaction_flags(
            df_no_dt,
            [zone],
            settings,
            timeframe="5min",
            last_reversals=[sig_naive],
        )
        self.assertIsNotNone(r_info_no_dt)
        self.assertTrue(flags_no_dt["wick_touch"])
        self.assertFalse(flags_no_dt["reversal_signal"])

    def test_impulse_zones_nan_atr_blocks_false_positives_and_preserves_symmetry(self) -> None:
        df_nan = _make_ohlcv(12)
        df_nan["atr"] = np.nan
        df_nan.loc[df_nan.index[-2], ["open", "low", "high", "close"]] = [2000.0, 1999.0, 2020.0, 2019.0]
        self.assertEqual(_impulse_zones(df_nan, "15min", lookback=50, atr_mult=1.6), [])

        df_buy = _make_ohlcv(12, step=0.2, span=2.0)
        df_buy["atr"] = 2.0
        df_buy.loc[df_buy.index[6], ["open", "low", "high", "close"]] = [2001.0, 2000.5, 2008.0, 2007.5]
        df_sell = _mirror_ohlcv(df_buy, pivot=4000.0)
        df_sell["atr"] = 2.0

        z_buy = _impulse_zones(df_buy, "15min", lookback=50, atr_mult=1.6)
        z_sell = _impulse_zones(df_sell, "15min", lookback=50, atr_mult=1.6)
        self.assertEqual(len(z_buy), 1)
        self.assertEqual(len(z_sell), 1)
        self.assertEqual(z_buy[0].bias, "buy")
        self.assertEqual(z_sell[0].bias, "sell")
        self.assertAlmostEqual(z_buy[0].lower + z_sell[0].upper, 4000.0, places=6)
        self.assertAlmostEqual(z_buy[0].upper + z_sell[0].lower, 4000.0, places=6)

    def test_build_snapshot_tolerates_malformed_plan_key_levels(self) -> None:
        frames = {
            "9min": _make_ohlcv(40, freq="9min"),
            "15min": _make_ohlcv(40, freq="15min"),
            "1h": _make_ohlcv(40, freq="1h"),
            "4h": _make_ohlcv(40, freq="4h"),
        }
        fake_lmap = {
            "symbols": {
                "XAUUSDc": {
                    "key_levels": [
                        {"label": "NONE_PX", "price": None},
                        {"label": "BOOL_PX", "price": True},
                        {"label": "STR_PX", "price": "not_a_number"},
                        {"label": "NAN_PX", "price": float("nan")},
                        {"label": "INF_PX", "price": float("inf")},
                        {"label": "VALID_KL", "price": 1995.0, "side": "sell_side"},
                    ]
                }
            }
        }
        settings = Settings(_env_file=None)
        with patch("app.liquidity_context.load_liquidity_map", return_value=fake_lmap):
            snap = build_snapshot(pd.DataFrame(), settings, symbol="XAUUSDc", frames_override=frames)
        self.assertEqual(snap.symbol, "XAUUSDc")
        self.assertEqual(len(snap.plan_keys), 1)
        self.assertAlmostEqual(snap.plan_keys[0].level, 1995.0)

    def test_merge_preserving_manual_plan_utc_window_dedup_and_malformed_prices(self) -> None:
        now_dt = datetime(2026, 12, 28, 10, 0, tzinfo=timezone.utc)
        existing = {
            "news_blackout_windows": [
                {
                    "title": "US CPI",
                    "start_utc": "2026-12-28T20:30:00+07:00",
                    "end_utc": "2026-12-28T21:15:00+07:00",
                    "manual": True,
                },
                {
                    "title": "Manual Speech",
                    "start_utc": "2026-12-28T22:00:00+07:00",
                    "end_utc": "2026-12-28T23:00:00+07:00",
                    "manual": True,
                },
            ],
            "symbols": {
                "XAUUSDc": {
                    "hidden_auto_keys": [
                        {"label": "BAD1", "price": None},
                        {"label": "BAD2", "price": False},
                        {"label": "BAD3", "price": "abc"},
                        {"label": "PDL", "price": 2610.5},
                    ],
                    "key_levels": [
                        {"label": "BAD_MAN", "price": None, "manual": True},
                        {"label": "PIN_MAN", "price": 2605.25, "manual": True},
                    ],
                }
            },
        }
        fresh = {
            "news_blackout_windows": [
                {
                    "title": "us cpi",
                    "start_utc": "2026-12-28T13:30:00Z",
                    "end_utc": "2026-12-28T14:15:00Z",
                }
            ],
            "symbols": {
                "XAUUSDc": {
                    "key_levels": [
                        {"label": "PDL", "price": 2610.5},
                        {"label": "PDH", "price": 2650.0},
                        {"label": "AUTO_BAD", "price": float("nan")},
                    ],
                    "avoid_zones": [],
                }
            },
        }
        merged = merge_preserving_manual_plan(existing, fresh, now_utc=now_dt)
        wins = merged["news_blackout_windows"]
        self.assertEqual(len(wins), 2)
        titles = [w["title"].lower() for w in wins]
        self.assertEqual(titles, ["us cpi", "manual speech"])

        kls = merged["symbols"]["XAUUSDc"]["key_levels"]
        labels = [k["label"] for k in kls]
        self.assertIn("PIN_MAN", labels)
        self.assertIn("PDH", labels)
        self.assertNotIn("PDL", labels)
        self.assertNotIn("BAD_MAN", labels)

    def test_cluster_key_levels_skips_non_finite_and_invalid_prices(self) -> None:
        raw_levels = [
            {"kind": "pdh", "price": None, "side": "sell"},
            {"kind": "pdh", "price": True, "side": "sell"},
            {"kind": "pdh", "price": "bad", "side": "sell"},
            {"kind": "pdh", "price": float("nan"), "side": "sell"},
            {"kind": "pdh", "price": float("inf"), "side": "sell"},
            {"kind": "pdh", "price": 2650.0, "side": "sell", "base_score": 3.5},
            {"kind": "pwh", "price": 2650.2, "side": "sell", "base_score": 4.2},
        ]
        clustered = _cluster_key_levels("XAUUSDc", raw_levels, 0.5)
        self.assertEqual(len(clustered), 1)
        self.assertAlmostEqual(float(clustered[0]["price"]), 2650.2)


class SmcRiskAndStrategyWaveAlphaTests(unittest.TestCase):
    def test_momentum_tp_extension_sanitizes_opposing_levels_symmetrically(self) -> None:
        f15_buy = _make_ohlcv(30, freq="15min", base=2000.0, step=1.2, span=2.0)
        f15_buy.loc[f15_buy.index[-3:], ["open", "low", "high", "close"]] = [
            [2035.0, 2034.8, 2041.0, 2040.5],
            [2040.5, 2040.2, 2046.5, 2046.0],
            [2046.0, 2045.8, 2052.5, 2052.0],
        ]
        f15_sell = _mirror_ohlcv(f15_buy, pivot=4000.0)

        dirty_levels_buy = [None, True, "bad", float("nan"), float("inf"), 2200.0]
        dirty_levels_sell = [None, False, "bad", float("nan"), float("-inf"), 4000.0 - 2200.0]

        ok_b, sl_b, tp_b, _ = check_momentum_tp_extension(
            side="buy",
            entry=Decimal("2030.0"),
            current_sl=Decimal("2020.0"),
            current_tp=Decimal("2054.0"),
            current_price=Decimal("2052.0"),
            frame_15m=f15_buy,
            extension_count=0,
            initial_risk=Decimal("10.0"),
            opposing_levels=dirty_levels_buy,
        )
        ok_s, sl_s, tp_s, _ = check_momentum_tp_extension(
            side="sell",
            entry=Decimal("1970.0"),
            current_sl=Decimal("1980.0"),
            current_tp=Decimal("1946.0"),
            current_price=Decimal("1948.0"),
            frame_15m=f15_sell,
            extension_count=0,
            initial_risk=Decimal("10.0"),
            opposing_levels=dirty_levels_sell,
        )
        self.assertTrue(ok_b)
        self.assertTrue(ok_s)
        assert sl_b is not None and tp_b is not None and sl_s is not None and tp_s is not None
        self.assertAlmostEqual(float(sl_b + sl_s), 4000.0, places=4)
        self.assertAlmostEqual(float(tp_b + tp_s), 4000.0, places=4)

        blk_b, _, _, _ = check_momentum_tp_extension(
            side="buy",
            entry=Decimal("2030.0"),
            current_sl=Decimal("2020.0"),
            current_tp=Decimal("2054.0"),
            current_price=Decimal("2052.0"),
            frame_15m=f15_buy,
            extension_count=0,
            initial_risk=Decimal("10.0"),
            opposing_levels=[None, 2055.0],
        )
        blk_s, _, _, _ = check_momentum_tp_extension(
            side="sell",
            entry=Decimal("1970.0"),
            current_sl=Decimal("1980.0"),
            current_tp=Decimal("1946.0"),
            current_price=Decimal("1948.0"),
            frame_15m=f15_sell,
            extension_count=0,
            initial_risk=Decimal("10.0"),
            opposing_levels=[None, 1945.0],
        )
        self.assertFalse(blk_b)
        self.assertFalse(blk_s)

    def test_safe_fallback_atr_and_nan_frames_never_leak_nan(self) -> None:
        nan_arr = np.full(25, np.nan)
        self.assertEqual(_safe_fallback_atr(nan_arr, nan_arr), 1e-9)

        df_nan = _make_ohlcv(40)
        for col in ("open", "high", "low", "close"):
            df_nan[col] = np.nan
        self.assertEqual(find_institutional_pois(df_nan, "buy"), [])
        origin = _detect_trend_origin(df_nan, "buy", swing_left=2)
        self.assertIsNone(origin.origin_price)
        self.assertIsNone(origin.origin_time)
        self.assertIsNone(_detect_accumulation_box_on_frame(df_nan, "4h"))
        phase, stretch, has_div = _classify_trend_phase(df_nan, "buy", origin, None, 2000.0)
        self.assertIn(phase, ("INITIATION", "ACCUMULATION_COMPRESSION", "EXPANSION"))
        self.assertTrue(math.isfinite(stretch))
        self.assertFalse(has_div)

        df_partial_nan = _make_ohlcv(30, step=0.05, span=0.5)
        df_partial_nan.loc[df_partial_nan.index[-3], ["high", "low", "close"]] = np.nan
        box_partial = _detect_accumulation_box_on_frame(df_partial_nan, "4h")
        if box_partial is not None:
            self.assertTrue(math.isfinite(box_partial.box_width_atr))

    def test_silver_bullet_zones_handles_nat_and_duplicate_timestamps(self) -> None:
        trig_df = _make_ohlcv(30, start="2026-06-15 13:30:00", freq="5min")
        setup_df = _make_ohlcv(30, start="2026-06-14 00:00:00", freq="1h")
        trig_df.loc[trig_df.index[-1], "datetime"] = pd.NaT
        zones_nat, _, _ = find_silver_bullet_zones(
            trig_df,
            setup_df,
            "buy",
            bar_close_utc=pd.Timestamp("2026-06-15 14:30:00", tz="UTC"),
        )
        self.assertIsInstance(zones_nat, list)

        trig_dup = _make_ohlcv(30, start="2026-06-15 13:30:00", freq="5min")
        trig_dup.loc[trig_dup.index[-1], "datetime"] = trig_dup.loc[trig_dup.index[-2], "datetime"]
        zones_dup, _, _ = find_silver_bullet_zones(trig_dup, setup_df, "buy")
        self.assertIsInstance(zones_dup, list)

    def test_is_in_dead_rollover_matches_vector_session_masks_across_wrap_modes(self) -> None:
        ts_grid = pd.date_range("2026-06-15 00:00:00", periods=24 * 4, freq="15min", tz="UTC")
        ts_msc = (ts_grid.as_unit("ns").astype("int64") // 1_000_000).to_numpy(dtype=np.int64)

        for st_hr, en_hr, en_mn in ((21, 0, 30), (21, 2, 15), (1, 3, 45), (21, 21, 30)):
            vec_masks = compute_session_masks(
                ts_msc,
                rollover_start_hour_utc=st_hr,
                rollover_end_hour_utc=en_hr,
                rollover_end_minute_utc=en_mn,
            )
            scalar_flags = np.array(
                [
                    is_in_dead_rollover(
                        int(t.hour),
                        int(t.minute),
                        start_hour_utc=st_hr,
                        end_hour_utc=en_hr,
                        end_minute_utc=en_mn,
                    )
                    for t in ts_grid
                ],
                dtype=bool,
            )
            np.testing.assert_array_equal(vec_masks.rollover_mask, scalar_flags)

    def test_antitrap_shield_honors_explicit_weekend_and_inducement_overrides(self) -> None:
        sat_df = _make_ohlcv(25, start="2026-06-13 08:00:00", freq="15min")
        sat_ts = pd.Timestamp("2026-06-13 12:00:00", tz="UTC")
        z_buy = SMCZone(
            lower=1998.0,
            upper=2002.0,
            side="buy",
            kind="ob",
            formed_at=pd.Timestamp("2026-06-13 09:00:00", tz="UTC"),
        )
        c_on, _ = check_smart_antitrap_shield(
            "BTCUSDc",
            "buy",
            "L1",
            sat_df,
            confirm_time=sat_ts,
            has_mss=False,
            active_zone=z_buy,
            weekend_require_mss=True,
        )
        c_off, _ = check_smart_antitrap_shield(
            "BTCUSDc",
            "buy",
            "L1",
            sat_df,
            confirm_time=sat_ts,
            has_mss=False,
            active_zone=z_buy,
            weekend_require_mss=False,
        )
        self.assertEqual(c_on, "weekend_crypto_no_mss")
        self.assertIsNone(c_off)

        mon_df = _make_ohlcv(25, start="2026-06-15 08:00:00", freq="15min")
        fvg_buy = SMCZone(
            lower=2005.0,
            upper=2008.0,
            side="buy",
            kind="fvg",
            formed_at=pd.Timestamp("2026-06-15 09:00:00", tz="UTC"),
        )
        ob_below = SMCZone(
            lower=1998.0,
            upper=2002.0,
            side="buy",
            kind="ob",
            formed_at=pd.Timestamp("2026-06-15 07:00:00", tz="UTC"),
        )
        ind_on, _ = check_smart_antitrap_shield(
            "XAUUSDc",
            "buy",
            "L1",
            mon_df,
            atr_val=2.0,
            has_mss=False,
            active_zone=fvg_buy,
            planned_stop=2001.0,
            intact_obs=[ob_below],
            setup_atr=4.0,
            enable_fvg_inducement_shield=True,
        )
        ind_off, _ = check_smart_antitrap_shield(
            "XAUUSDc",
            "buy",
            "L1",
            mon_df,
            atr_val=2.0,
            has_mss=False,
            active_zone=fvg_buy,
            planned_stop=2001.0,
            intact_obs=[ob_below],
            setup_atr=4.0,
            enable_fvg_inducement_shield=False,
        )
        self.assertEqual(ind_on, "fvg_inducement_under_ob")
        self.assertIsNone(ind_off)


class ExperimentalFlowsWaveAlphaTests(unittest.TestCase):
    def test_all_34_default_experimental_flows_match_seed_strategy_params(self) -> None:
        seed = json.loads(Path("configs/flows_seed.json").read_text(encoding="utf-8"))
        by_id = {c.flow_id: asdict(c) for c in DEFAULT_EXPERIMENTAL_FLOWS}
        self.assertEqual(set(by_id.keys()), set(seed.keys()))
        op_keys = {"enabled", "live_mode", "initial_balance"}
        for fid, cfg_dict in sorted(by_id.items()):
            seed_row = seed[fid]
            for key, val in cfg_dict.items():
                if key in op_keys:
                    continue
                self.assertEqual(seed_row.get(key), val, f"{fid}.{key} mismatch")

    def test_range_mean_reversion_quote_freshness_retry_unlocks_and_recovers(self) -> None:
        b10_base = next(c for c in DEFAULT_EXPERIMENTAL_FLOWS if c.flow_id == "B10")
        with tempfile.TemporaryDirectory() as tmp:
            cfg = replace(
                b10_base,
                db_path=str(Path(tmp) / "b10_retry.sqlite3"),
                live_mode=False,
                asia_weekend_only=False,
                london_ny_only=False,
                session_start_utc=None,
                session_end_utc=None,
                tp_mode="legacy_rr",
            )
            settings = Settings(_env_file=None, paper_db_path=str(Path(tmp) / "main.sqlite3"))
            md = MagicMock()
            md.get_quote_age_seconds.return_value = 0.5
            md.get_latest_quote.return_value = None
            runner = ExperimentalFlowRunner(cfg, md, settings)

            f_trig = _make_ohlcv(60, start="2026-06-15 00:00:00", freq="15min", base=65000.0, step=5.0, span=80.0)
            f_setup = _make_ohlcv(60, start="2026-06-13 00:00:00", freq="1h", base=65000.0, step=5.0, span=150.0)
            f_macro = _make_ohlcv(60, start="2026-06-05 00:00:00", freq="4h", base=65000.0, step=5.0, span=300.0)
            frames = {"15min": f_trig, "1h": f_setup, "4h": f_macro}
            latest_ts = pd.Timestamp(f_trig["datetime"].iloc[-1])

            fake_zone = SMCZone(
                lower=64900.0,
                upper=65050.0,
                side="buy",
                kind="range_mean_reversion",
                formed_at=latest_ts,
            )
            bar_close_msc = int((latest_ts + pd.Timedelta(minutes=15)).timestamp() * 1000)
            q1 = Quote(
                symbol="BTCUSDc",
                time_msc=bar_close_msc + 1000,
                bid=Decimal("65100.0"),
                ask=Decimal("65110.0"),
                cursor="c1",
            )
            q2 = Quote(
                symbol="BTCUSDc",
                time_msc=bar_close_msc + 5000,
                bid=Decimal("65102.0"),
                ask=Decimal("65112.0"),
                cursor="c2",
            )

            filled_pos = SimpleNamespace(
                position_id="9001",
                symbol="BTCUSDc",
                side="buy",
                entry_price=Decimal("65112.0"),
                stop_loss=Decimal("64800.0"),
                take_profit=Decimal("65600.0"),
            )
            runner._paper_service.open_position_with_risk = MagicMock(
                side_effect=[
                    RuntimeError("Báo giá BTCUSDc đã cũ; không thể giao dịch."),
                    filled_pos,
                ]
            )

            with patch(
                "app.experimental_flows.evaluate_range_mean_reversion_signal",
                return_value=("buy", fake_zone, "RMR BUY test"),
            ):
                runner.on_quote(q1, frames)
                self.assertTrue(runner.has_pending_quote_retry())
                self.assertNotEqual(runner._last_evaluated_bar_ts, latest_ts)

                runner._try_pending_quote_retry(q2)
                self.assertFalse(runner.has_pending_quote_retry())
                self.assertEqual(runner._last_evaluated_bar_ts, latest_ts)
                self.assertEqual(runner._paper_service.open_position_with_risk.call_count, 2)

    def test_thread_safe_override_cache_concurrent_isolation(self) -> None:
        errors: list[Exception] = []

        def _worker(tid: int) -> None:
            try:
                for i in range(120):
                    key = f"db_{tid % 3}_{i % 5}"
                    _DB_FLOW_OVERRIDES_LAST_GOOD[key] = {"X1": {"swing_left": i}}
                    got = _DB_FLOW_OVERRIDES_LAST_GOOD.get(key)
                    if isinstance(got, dict) and "X1" in got:
                        got["X1"]["swing_left"] = -999
                    snap = _DB_FLOW_OVERRIDES_LAST_GOOD.copy()
                    self.assertIsInstance(snap, dict)
                    if i % 4 == 0:
                        _DB_FLOW_OVERRIDES_LAST_GOOD.pop(key, None)
                    _LEGACY_JSON_LAST_GOOD[key] = {"B1": {"primary_rr": 1.5}}
                    _LEGACY_JSON_LAST_GOOD.pop(key, None)
            except Exception as exc:
                errors.append(exc)

        try:
            threads = [threading.Thread(target=_worker, args=(t,)) for t in range(8)]
            for th in threads:
                th.start()
            for th in threads:
                th.join(timeout=10.0)
            self.assertEqual(errors, [])

            _DB_FLOW_OVERRIDES_LAST_GOOD["iso_check"] = {"X1": {"swing_left": 4}}
            alias = _DB_FLOW_OVERRIDES_LAST_GOOD.get("iso_check")
            alias["X1"]["swing_left"] = 99
            self.assertEqual(_DB_FLOW_OVERRIDES_LAST_GOOD["iso_check"]["X1"]["swing_left"], 4)
        finally:
            _DB_FLOW_OVERRIDES_LAST_GOOD.clear()
            _LEGACY_JSON_LAST_GOOD.clear()


class VectorCoreWaveAlphaTests(unittest.TestCase):
    def test_single_source_parquet_dedup_matches_mmap_bundle_1_to_1(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            main_dir = root / "ohlcv_main"
            ticks_dir = root / "ticks"
            mmap_dir = root / "mmap"
            (main_dir / "15min" / "XAUUSDC").mkdir(parents=True)
            (ticks_dir / "XAUUSDC").mkdir(parents=True)

            df_raw = pd.DataFrame(
                {
                    "datetime": [
                        pd.Timestamp("2026-06-15 08:15:00", tz="UTC"),
                        pd.NaT,
                        pd.Timestamp("2026-06-15 08:00:00", tz="UTC"),
                        pd.Timestamp("2026-06-15 08:15:00", tz="UTC"),
                    ],
                    "open": [2001.0, 9999.0, 2000.0, 2002.0],
                    "high": [2003.0, 9999.0, 2002.0, 2005.0],
                    "low": [2000.0, 9999.0, 1999.0, 2001.5],
                    "close": [2002.0, 9999.0, 2001.0, 2004.5],
                    "volume": [10.0, 1.0, 12.0, 25.0],
                }
            )
            df_raw.to_parquet(main_dir / "15min" / "XAUUSDC" / "data.parquet", index=False)

            direct_frames = load_merged_symbol_frames(
                "XAUUSDc",
                ("15min",),
                main_ohlcv_dir=main_dir,
            )
            tensors, _, stream = load_merged_symbol_tensors(
                "XAUUSDc",
                ("15min",),
                pd.Timestamp("2026-06-15 08:00:00", tz="UTC"),
                main_ohlcv_dir=main_dir,
                parquet_ticks_dir=ticks_dir,
            )
            bundle = MmapBundle.export(
                mmap_dir,
                {"XAUUSDC": tensors},
                {"XAUUSDC": stream},
            )
            try:
                mmap_frames = bundle.get_symbol_frames("XAUUSDc", timeframes=("15min",))
                pd.testing.assert_frame_equal(direct_frames["15min"], mmap_frames["15min"])
                self.assertEqual(len(direct_frames["15min"]), 2)
                self.assertAlmostEqual(float(direct_frames["15min"]["close"].iloc[-1]), 2004.5)
            finally:
                bundle.close()
                MmapBundle.cleanup(mmap_dir)
            self.assertFalse(mmap_dir.exists())

    def test_batch_compute_trade_excursions_rejects_mismatched_array_lengths(self) -> None:
        with self.assertRaises(ValueError):
            batch_compute_trade_excursions(
                entries_msc=[1000, 2000],
                exits_msc=[3000],
                sides_is_buy=[True, True],
                entries=[10.0, 10.5],
                sls=[9.0, 9.5],
                tps=[12.0, 12.5],
                risks=[1.0, 1.0],
                r_mults=[1.5, 1.5],
                outcomes=["TP", "TP"],
                lifecycle_notes=["", ""],
                stream=None,
            )


class BacktestParityAndPortfolioReplayWaveAlphaTests(unittest.TestCase):
    def test_ieee754_displacement_boundary_matches_has_mss_displacement_1_to_1(self) -> None:
        ts = pd.date_range("2026-06-15 08:00:00", periods=15, freq="5min", tz="UTC")
        highs = [1.1030, 1.1028, 1.1035, 1.1027, 1.1026, 1.1025, 1.1028, 1.1032, 1.1027, 1.1025, 1.1026, 1.1027, 1.1028, 1.1027, 1.1040]
        lows = [h - 0.0060 for h in highs]
        opens = [1.1000] * 14 + [1.1006]
        closes = [1.1002] * 14 + [1.1036]
        df = pd.DataFrame(
            {
                "datetime": ts,
                "open": opens,
                "high": highs,
                "low": lows,
                "close": closes,
                "volume": [100.0] * 15,
            }
        )
        atr_val = float(atr(df, 14).iloc[-1])
        body_val = abs(float(df["close"].iloc[-1]) - float(df["open"].iloc[-1]))
        exact_mult = body_val / atr_val
        ok_mss = has_mss_displacement(df, "buy", displacement_atr=exact_mult, swing_window=2)
        fast_prefilter_passes = not (atr_val > 0 and (body_val / atr_val) + 1e-9 < exact_mult)
        self.assertTrue(ok_mss)
        self.assertEqual(fast_prefilter_passes, ok_mss)

    def test_ensure_dol_htf_overrides_enforces_4h_opposing_ob_symmetrically(self) -> None:
        h4_buy = _make_ohlcv(50, start="2026-05-01 00:00:00", freq="4h", base=2000.0, step=0.2, span=4.0)
        h4_buy.loc[h4_buy.index[-10], ["open", "high", "low", "close"]] = [2020.0, 2023.0, 2019.0, 2022.0]
        h4_buy.loc[h4_buy.index[-9], ["open", "high", "low", "close"]] = [2022.0, 2027.0, 2021.0, 2026.5]
        h4_buy.loc[h4_buy.index[-8], ["open", "high", "low", "close"]] = [2026.5, 2026.8, 2004.0, 2005.0]
        for k in range(-7, 0):
            h4_buy.loc[h4_buy.index[k], ["open", "high", "low", "close"]] = [2009.0, 2013.0, 2007.0, 2011.0]

        h1_buy = _make_ohlcv(80, start="2026-05-06 00:00:00", freq="1h", base=2008.0, step=0.05, span=2.0)
        s_buy = _make_ohlcv(80, start="2026-05-08 08:00:00", freq="15min", base=2010.0, step=0.02, span=1.5)
        t_buy = _make_ohlcv(40, start="2026-05-09 01:00:00", freq="5min", base=2012.0, step=0.02, span=1.2)

        h4_sell = _mirror_ohlcv(h4_buy, pivot=4000.0)
        h1_sell = _mirror_ohlcv(h1_buy, pivot=4000.0)
        s_sell = _mirror_ohlcv(s_buy, pivot=4000.0)
        t_sell = _mirror_ohlcv(t_buy, pivot=4000.0)

        ov_buy = blp._ensure_dol_htf_overrides(
            {"5min": t_buy, "15min": s_buy, "1h": h1_buy, "4h": h4_buy},
            {"tp_mode": "tiered_clear_path_dol"},
        )
        ov_sell = blp._ensure_dol_htf_overrides(
            {"5min": t_sell, "15min": s_sell, "1h": h1_sell, "4h": h4_sell},
            {"tp_mode": "tiered_clear_path_dol"},
        )
        self.assertIn("dol_htf_lookup", ov_buy)
        self.assertIn("dol_htf_lookup", ov_sell)

        b_pool = LiquidityPool(
            kind="PDH",
            price=2035.0,
            side="buy",
            formed_at=pd.Timestamp("2026-05-01 00:00:00", tz="UTC"),
            touch_count=2,
            score=4.5,
            source_tf="1d",
        )
        s_pool = LiquidityPool(
            kind="PDL",
            price=4000.0 - 2035.0,
            side="sell",
            formed_at=pd.Timestamp("2026-05-01 00:00:00", tz="UTC"),
            touch_count=2,
            score=4.5,
            source_tf="1d",
        )
        z_b = SMCZone(
            lower=2006.0,
            upper=2013.0,
            side="buy",
            kind="ob",
            formed_at=pd.Timestamp("2026-05-08 12:00:00", tz="UTC"),
        )
        z_s = SMCZone(
            lower=4000.0 - 2013.0,
            upper=4000.0 - 2006.0,
            side="sell",
            kind="ob",
            formed_at=pd.Timestamp("2026-05-08 12:00:00", tz="UTC"),
        )

        with patch.object(blp, "_get_pit_external_pools", return_value=[b_pool]):
            res_buy = blp._compute_live_sl_tp(
                "XAUUSDc",
                "X1",
                "buy",
                2014.0,
                z_b,
                t_buy,
                s_buy,
                h4_buy,
                trig_tf="5min",
                setup_tf="15min",
                macro_tf="4h",
                swing_left=2,
                buf_mult=0.5,
                primary_rr=1.6,
                poi_kind="smc_poi_stack",
                **ov_buy,
            )
        with patch.object(blp, "_get_pit_external_pools", return_value=[s_pool]):
            res_sell = blp._compute_live_sl_tp(
                "XAUUSDc",
                "X1",
                "sell",
                4000.0 - 2014.0,
                z_s,
                t_sell,
                s_sell,
                h4_sell,
                trig_tf="5min",
                setup_tf="15min",
                macro_tf="4h",
                swing_left=2,
                buf_mult=0.5,
                primary_rr=1.6,
                poi_kind="smc_poi_stack",
                **ov_sell,
            )
        self.assertIsNone(res_buy)
        self.assertIsNone(res_sell)

    def test_pit_external_pool_cache_bucket_tracks_mid_hour_formed_at(self) -> None:
        h1 = _make_ohlcv(20, start="2026-06-15 00:00:00", freq="1h")
        mid_pool = LiquidityPool(
            kind="EQH",
            price=2050.0,
            side="buy",
            formed_at=pd.Timestamp("2026-06-15 10:15:00", tz="UTC"),
            touch_count=2,
            score=3.2,
            source_tf="15min",
        )
        t_before = pd.Timestamp("2026-06-15 10:10:00", tz="UTC")
        t_after = pd.Timestamp("2026-06-15 10:20:00", tz="UTC")
        with (
            patch.object(blp, "_resolve_bt_archive_dir", return_value=None),
            patch("app.liquidity_context.get_external_liquidity_pools", return_value=[mid_pool]),
        ):
            b1 = blp._pit_external_pool_cache_bucket("XAUUSDc", t_before)
            b2 = blp._pit_external_pool_cache_bucket("XAUUSDc", t_after)
            p_before = blp._get_pit_external_pools("XAUUSDc", t_before, h1)
            p_after = blp._get_pit_external_pools("XAUUSDc", t_after, h1)
        self.assertNotEqual(b1, b2)
        self.assertEqual(len(p_before), 0)
        self.assertEqual(len(p_after), 1)

    def test_portfolio_replay_handles_open_trades_malformed_dates_and_custom_cooldown(self) -> None:
        records = [
            SimpleNamespace(
                flow_id="B1",
                symbol="BTCUSDc",
                side="buy",
                entry_utc="2026-06-15T08:00:00+00:00",
                exit_utc=None,
                outcome="OPEN",
                r_mult=0.0,
                tick_exact=True,
            ),
            SimpleNamespace(
                flow_id="B1",
                symbol="BTCUSDc",
                side="buy",
                entry_utc="2026-06-15T09:00:00+00:00",
                exit_utc="2026-06-15T09:30:00+00:00",
                outcome="TP",
                r_mult=1.5,
                tick_exact=True,
            ),
            SimpleNamespace(
                flow_id="B2",
                symbol="BTCUSDc",
                side="buy",
                entry_utc=None,
                exit_utc="2026-06-15T09:00:00+00:00",
                outcome="TP",
                r_mult=1.5,
                tick_exact=True,
            ),
            SimpleNamespace(
                flow_id="B5",
                symbol="BTCUSDc",
                side="buy",
                entry_utc="2026-06-15T10:00:00+00:00",
                exit_utc="2026-06-15T10:30:00+00:00",
                outcome="SL",
                r_mult=-1.0,
                tick_exact=True,
            ),
            SimpleNamespace(
                flow_id="B5",
                symbol="BTCUSDc",
                side="buy",
                entry_utc="2026-06-15T15:00:00+00:00",
                exit_utc="2026-06-15T15:30:00+00:00",
                outcome="TP",
                r_mult=1.6,
                tick_exact=True,
            ),
        ]
        res = replay_portfolio(
            records,
            start_equity=float("nan"),
            risk_fraction=float("nan"),
            btc_sl_cooldown_hours=6.0,
        )
        self.assertEqual(len(res.accepted), 2)
        self.assertEqual(len(res.rejected), 2)
        reasons = [r[1] for r in res.rejected]
        self.assertEqual(reasons, ["flow_busy", "btc_same_side_sl_cooldown_6h"])
        self.assertTrue(np.isfinite(res.final_equity))


if __name__ == "__main__":
    unittest.main()

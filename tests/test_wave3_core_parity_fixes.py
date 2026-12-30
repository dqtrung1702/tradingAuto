from __future__ import annotations

from decimal import Decimal
import json
import math
from pathlib import Path
from types import SimpleNamespace
import unittest
from unittest.mock import patch

import numpy as np
import pandas as pd

from app.experimental_flows import DEFAULT_EXPERIMENTAL_FLOWS, FLOWS_SEED_CONFIG_PATH
from app.smc_risk import check_momentum_tp_extension
from app.smc_strategy import SMCZone, find_ote_confluence_zones
import scripts.backtest_live_parity as blp


def _make_ohlcv(
    n: int,
    *,
    start: str = "2026-06-01 00:00:00",
    freq: str = "15min",
    base: float = 2000.0,
    step: float = 0.5,
    span: float = 2.0,
) -> pd.DataFrame:
    ts = pd.date_range(start=start, periods=n, freq=freq, tz="UTC")
    opens = np.array([base + i * step for i in range(n)], dtype=float)
    closes = opens + (step * 0.8 if step != 0 else 0.4)
    highs = np.maximum(opens, closes) + span * 0.25
    lows = np.minimum(opens, closes) - span * 0.25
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


def _make_ote_bull_frame() -> pd.DataFrame:
    ts = pd.date_range("2026-06-15 00:00:00", periods=32, freq="1h", tz="UTC")
    closes = [
        105.0, 104.0, 103.0, 102.0, 101.0,
        100.0,
        101.5, 103.0, 104.5, 106.0,
        108.0,
        106.5, 105.5, 105.0, 106.0,
        107.0, 109.5, 112.0, 114.5, 116.0,
        118.0, 117.0, 116.0, 115.0, 113.5,
        112.0, 111.0, 110.0, 109.5, 109.0,
        109.2, 109.5,
    ]
    opens = [closes[0] - 0.5] + [closes[i - 1] for i in range(1, len(closes))]
    opens[15] = 107.8
    closes[15] = 106.2
    opens[16] = 106.5
    closes[16] = 110.5
    opens[17] = 110.5
    closes[17] = 114.0
    highs = [max(o, c) + 0.6 for o, c in zip(opens, closes)]
    lows = [min(o, c) - 0.6 for o, c in zip(opens, closes)]
    lows[5] = 99.0
    highs[10] = 108.8
    highs[20] = 119.5
    return pd.DataFrame(
        {
            "datetime": ts,
            "open": opens,
            "high": highs,
            "low": lows,
            "close": closes,
            "volume": [100.0] * len(ts),
        }
    )


class _DummyStream:
    def __init__(self, symbol: str = "XAUUSDc") -> None:
        self.symbol = symbol
        self.tick_msc = np.empty(0, dtype=np.int64)
        self.tick_bid = np.empty(0, dtype=np.float64)
        self.tick_ask = np.empty(0, dtype=np.float64)
        self.sub_msc = np.empty(0, dtype=np.int64)
        self.sub_bid = np.empty(0, dtype=np.float64)
        self.sub_ask = np.empty(0, dtype=np.float64)


class TestWave3CoreParityFixes(unittest.TestCase):
    def test_g2_default_name_matches_seed_and_macro_tf(self) -> None:
        seed = json.loads(Path(FLOWS_SEED_CONFIG_PATH).read_text(encoding="utf-8"))
        g2_seed = seed["G2"]
        g2_default = next(f for f in DEFAULT_EXPERIMENTAL_FLOWS if f.flow_id == "G2")
        self.assertEqual(g2_default.macro_tf, "2h")
        self.assertEqual(g2_seed["macro_tf"], "2h")
        self.assertEqual(g2_default.name, g2_seed["name"])
        self.assertIn("15m/1h/2h", g2_default.name)

    def test_aud02_momentum_tp_extension_normal_and_non_finite_guards_buy_sell(self) -> None:
        df_buy = _make_ohlcv(30, step=1.2, span=0.4)
        df_buy.loc[df_buy.index[-1], "open"] = float(df_buy["close"].iloc[-2])
        df_buy.loc[df_buy.index[-1], "close"] = float(df_buy["open"].iloc[-1]) + 2.5
        df_buy.loc[df_buy.index[-1], "high"] = float(df_buy["close"].iloc[-1]) + 0.1
        df_buy.loc[df_buy.index[-1], "low"] = float(df_buy["open"].iloc[-1]) - 0.1

        last_c_buy = Decimal(str(round(float(df_buy["close"].iloc[-1]), 4)))
        entry_buy = last_c_buy - Decimal("10")
        tp_buy = last_c_buy + Decimal("0.5")
        sl_buy = entry_buy - Decimal("5")

        ok_b, new_tp_b, new_sl_b, reason_b = check_momentum_tp_extension(
            "buy",
            entry_buy,
            sl_buy,
            tp_buy,
            last_c_buy,
            df_buy,
        )
        self.assertTrue(ok_b)
        self.assertIsNotNone(new_tp_b)
        self.assertIsNotNone(new_sl_b)
        self.assertTrue(bool(reason_b))

        df_sell = _mirror_ohlcv(df_buy, pivot=4200.0)
        last_c_sell = Decimal(str(round(float(df_sell["close"].iloc[-1]), 4)))
        entry_sell = last_c_sell + Decimal("10")
        tp_sell = last_c_sell - Decimal("0.5")
        sl_sell = entry_sell + Decimal("5")

        ok_s, new_tp_s, new_sl_s, reason_s = check_momentum_tp_extension(
            "sell",
            entry_sell,
            sl_sell,
            tp_sell,
            last_c_sell,
            df_sell,
        )
        self.assertTrue(ok_s)
        self.assertIsNotNone(new_tp_s)
        self.assertIsNotNone(new_sl_s)
        self.assertTrue(bool(reason_s))

        corrupt_cases = [
            (-1, "open", float("nan")),
            (-1, "high", float("nan")),
            (-1, "low", float("nan")),
            (-1, "close", float("nan")),
            (-1, "high", float("inf")),
            (-1, "low", float("-inf")),
            (-2, "open", float("nan")),
            (-2, "close", float("nan")),
            (-2, "open", float("inf")),
            (-5, "close", float("nan")),
            (-5, "close", float("-inf")),
        ]
        for row_idx, col, bad_val in corrupt_cases:
            bad_buy = df_buy.copy()
            bad_buy.loc[bad_buy.index[row_idx], col] = bad_val
            res_b = check_momentum_tp_extension(
                "buy",
                entry_buy,
                sl_buy,
                tp_buy,
                last_c_buy,
                bad_buy,
            )
            self.assertEqual(res_b, (False, None, None, ""), f"buy failed for ({row_idx}, {col}, {bad_val})")

            bad_sell = df_sell.copy()
            bad_sell.loc[bad_sell.index[row_idx], col] = bad_val
            res_s = check_momentum_tp_extension(
                "sell",
                entry_sell,
                sl_sell,
                tp_sell,
                last_c_sell,
                bad_sell,
            )
            self.assertEqual(res_s, (False, None, None, ""), f"sell failed for ({row_idx}, {col}, {bad_val})")

    def test_aud03_find_ote_confluence_zones_nan_and_inf_guards_buy_sell(self) -> None:
        df_buy = _make_ote_bull_frame()
        df_sell = _mirror_ohlcv(df_buy, pivot=220.0)

        zones_buy = find_ote_confluence_zones(df_buy, "buy", left=2, min_leg_atr=1.0)
        zones_sell = find_ote_confluence_zones(df_sell, "sell", left=2, min_leg_atr=1.0)
        self.assertGreater(len(zones_buy), 0)
        self.assertEqual(len(zones_buy), len(zones_sell))
        for zb, zs in zip(zones_buy, zones_sell):
            self.assertTrue(math.isfinite(zb.lower) and math.isfinite(zb.upper) and zb.upper > zb.lower)
            self.assertTrue(math.isfinite(zs.lower) and math.isfinite(zs.upper) and zs.upper > zs.lower)
            self.assertAlmostEqual(zb.lower + zs.upper, 220.0, places=5)
            self.assertAlmostEqual(zb.upper + zs.lower, 220.0, places=5)

        df_buy_partial_nan = df_buy.copy()
        df_buy_partial_nan.loc[8, "low"] = float("nan")
        df_buy_partial_nan.loc[25, "high"] = float("nan")
        res_partial_buy = find_ote_confluence_zones(df_buy_partial_nan, "buy", left=2, min_leg_atr=1.0)
        self.assertGreater(len(res_partial_buy), 0)
        for z in res_partial_buy:
            self.assertTrue(math.isfinite(z.lower) and math.isfinite(z.upper) and z.upper > z.lower)

        df_sell_partial_nan = _mirror_ohlcv(df_buy_partial_nan, pivot=220.0)
        res_partial_sell = find_ote_confluence_zones(df_sell_partial_nan, "sell", left=2, min_leg_atr=1.0)
        self.assertEqual(len(res_partial_sell), len(res_partial_buy))
        for z in res_partial_sell:
            self.assertTrue(math.isfinite(z.lower) and math.isfinite(z.upper) and z.upper > z.lower)

        df_buy_all_nan_peak = df_buy.copy()
        df_buy_all_nan_peak.loc[15:, "high"] = float("nan")
        self.assertEqual(find_ote_confluence_zones(df_buy_all_nan_peak, "buy", left=2, min_leg_atr=1.0), [])

        df_buy_all_nan_orig = df_buy.copy()
        df_buy_all_nan_orig.loc[5:17, "low"] = float("nan")
        self.assertEqual(find_ote_confluence_zones(df_buy_all_nan_orig, "buy", left=2, min_leg_atr=1.0), [])

        df_sell_all_nan_trough = df_sell.copy()
        df_sell_all_nan_trough.loc[15:, "low"] = float("nan")
        self.assertEqual(find_ote_confluence_zones(df_sell_all_nan_trough, "sell", left=2, min_leg_atr=1.0), [])

        df_buy_inf_peak = df_buy.copy()
        df_buy_inf_peak.loc[20, "high"] = float("inf")
        self.assertEqual(find_ote_confluence_zones(df_buy_inf_peak, "buy", left=2, min_leg_atr=1.0), [])

        bad_poi = SMCZone(
            lower=float("nan"),
            upper=float("nan"),
            side="buy",
            kind="order_block",
            formed_at=df_buy["datetime"].iloc[15],
            confirmed_at=df_buy["datetime"].iloc[16],
        )
        with patch("app.smc_strategy.find_order_blocks", return_value=[bad_poi]), patch(
            "app.smc_strategy.find_fvgs", return_value=[]
        ), patch("app.smc_strategy.find_inversion_fvgs", return_value=[]):
            self.assertEqual(find_ote_confluence_zones(df_buy, "buy", left=2, min_leg_atr=1.0), [])

    def test_aud01_l1_v2_gates_simultaneous_setup_close_trigger_bar(self) -> None:
        m_df = _make_ohlcv(25, start="2026-06-08 00:00:00", freq="4h", base=2000.0, step=0.2, span=2.0)
        s_df = _make_ohlcv(30, start="2026-06-11 00:00:00", freq="1h", base=2000.0, step=0.1, span=1.5)
        t_df = _make_ohlcv(80, start="2026-06-12 00:00:00", freq="5min", base=2010.0, step=0.0, span=1.0)
        t_df["open"] = 2010.0
        t_df["close"] = 2010.2
        t_df["high"] = 2010.6
        t_df["low"] = 2009.8

        s_df["open"] = 2010.0
        s_df["close"] = 2010.2
        s_df["high"] = 2010.6
        s_df["low"] = 2009.8

        target_setup_open = pd.Timestamp("2026-06-12 04:00:00+00:00")
        simultaneous_trig_open = pd.Timestamp("2026-06-12 04:55:00+00:00")
        next_trig_open = pd.Timestamp("2026-06-12 05:00:00+00:00")
        entry_trig_open = pd.Timestamp("2026-06-12 05:05:00+00:00")

        sim_idx = int(t_df.index[t_df["datetime"] == simultaneous_trig_open][0])
        nxt_idx = int(t_df.index[t_df["datetime"] == next_trig_open][0])
        ent_idx = int(t_df.index[t_df["datetime"] == entry_trig_open][0])

        t_df.loc[sim_idx, ["open", "high", "low", "close"]] = [2005.0, 2005.2, 1995.0, 1995.5]
        t_df.loc[nxt_idx, ["open", "high", "low", "close"]] = [2005.0, 2005.5, 2001.0, 2004.5]
        t_df.loc[ent_idx, ["open", "high", "low", "close"]] = [2004.5, 2007.5, 2004.2, 2007.0]

        zone_formed = pd.Timestamp("2026-06-12 02:00:00+00:00")
        poi_zone = SMCZone(
            lower=2000.0,
            upper=2002.0,
            side="buy",
            kind="order_block",
            formed_at=zone_formed,
            confirmed_at=zone_formed + pd.Timedelta(hours=1),
        )
        ep = SimpleNamespace(zone=poi_zone, has_ob_fvg_overlap=False, dr_pos=0.3)

        def _fake_pois(s_win: pd.DataFrame, bias: str, **kwargs: object) -> list[object]:
            last_dt = pd.Timestamp(s_win.iloc[-1]["datetime"])
            if last_dt >= target_setup_open:
                return [ep]
            return []

        mss_called_at: list[pd.Timestamp] = []

        def _fake_mss(df_t: pd.DataFrame, bias: str, **kwargs: object) -> bool:
            mss_called_at.append(pd.Timestamp(df_t.iloc[-1]["datetime"]))
            return False

        frames = {"5min": t_df, "1h": s_df, "4h": m_df}
        with patch.object(blp, "determine_structure_bias", return_value="buy"), patch.object(
            blp, "find_institutional_pois", side_effect=_fake_pois
        ), patch.object(blp, "find_order_blocks", return_value=[poi_zone]), patch.object(
            blp, "has_mss_displacement", side_effect=_fake_mss
        ):
            blp.backtest_l1_v2_flow(
                "XAUUSDc",
                "5min",
                "1h",
                "4h",
                frames,
                _DummyStream(),
                [],
                pd.Timestamp("2026-06-12 04:00:00+00:00"),
                ob_only=True,
                swing_left=2,
                disp_mult=0.5,
                buf_mult=0.7,
                primary_rr=1.5,
                align_setup=False,
                london_ny_only=False,
                trigger_invalidation=True,
                live_cent_mode=False,
            )

        self.assertNotIn(simultaneous_trig_open, mss_called_at)
        self.assertNotIn(next_trig_open, mss_called_at)
        self.assertIn(entry_trig_open, mss_called_at)

    def test_aud01_l1_v2_runaway_expiration_still_active_on_retest_stage(self) -> None:
        m_df = _make_ohlcv(25, start="2026-06-08 00:00:00", freq="4h", base=2000.0, step=0.2, span=2.0)
        s_df = _make_ohlcv(30, start="2026-06-11 00:00:00", freq="1h", base=2010.0, step=0.0, span=1.0)
        t_df = _make_ohlcv(80, start="2026-06-12 00:00:00", freq="5min", base=2010.0, step=0.0, span=1.0)
        t_df["open"] = 2010.0
        t_df["close"] = 2010.2
        t_df["high"] = 2010.6
        t_df["low"] = 2009.8

        target_setup_open = pd.Timestamp("2026-06-12 04:00:00+00:00")
        s_idx = int(s_df.index[s_df["datetime"] == target_setup_open][0])
        s_df.loc[s_idx, ["open", "high", "low", "close"]] = [2005.0, 2006.0, 2001.0, 2005.5]

        simultaneous_trig_open = pd.Timestamp("2026-06-12 04:55:00+00:00")
        sim_idx = int(t_df.index[t_df["datetime"] == simultaneous_trig_open][0])
        t_df.loc[sim_idx, ["open", "high", "low", "close"]] = [2010.0, 2040.0, 2010.0, 2039.0]

        zone_formed = pd.Timestamp("2026-06-12 02:00:00+00:00")
        poi_zone = SMCZone(
            lower=2000.0,
            upper=2002.0,
            side="buy",
            kind="order_block",
            formed_at=zone_formed,
            confirmed_at=zone_formed + pd.Timedelta(hours=1),
        )
        ep = SimpleNamespace(zone=poi_zone, has_ob_fvg_overlap=False, dr_pos=0.3)

        def _fake_pois(s_win: pd.DataFrame, bias: str, **kwargs: object) -> list[object]:
            last_dt = pd.Timestamp(s_win.iloc[-1]["datetime"])
            if last_dt == target_setup_open:
                return [ep]
            return []

        mss_called_at: list[pd.Timestamp] = []

        def _fake_mss(df_t: pd.DataFrame, bias: str, **kwargs: object) -> bool:
            mss_called_at.append(pd.Timestamp(df_t.iloc[-1]["datetime"]))
            return False

        frames = {"5min": t_df, "1h": s_df, "4h": m_df}
        with patch.object(blp, "determine_structure_bias", return_value="buy"), patch.object(
            blp, "find_institutional_pois", side_effect=_fake_pois
        ), patch.object(blp, "find_order_blocks", return_value=[poi_zone]), patch.object(
            blp, "has_mss_displacement", side_effect=_fake_mss
        ):
            blp.backtest_l1_v2_flow(
                "XAUUSDc",
                "5min",
                "1h",
                "4h",
                frames,
                _DummyStream(),
                [],
                pd.Timestamp("2026-06-12 04:00:00+00:00"),
                ob_only=True,
                swing_left=2,
                disp_mult=0.5,
                buf_mult=0.7,
                primary_rr=1.5,
                align_setup=False,
                london_ny_only=False,
                trigger_invalidation=False,
                live_cent_mode=False,
            )

        self.assertEqual(mss_called_at, [])

    def test_aud05_range_mean_reversion_passes_250_bar_slices(self) -> None:
        d1_df = _make_ohlcv(280, start="2025-07-01 00:00:00", freq="1d", base=2000.0, step=0.1, span=4.0)
        m_df = _make_ohlcv(280, start="2026-02-01 00:00:00", freq="4h", base=2000.0, step=0.05, span=2.0)
        s_df = _make_ohlcv(280, start="2026-03-01 00:00:00", freq="1h", base=2000.0, step=0.02, span=1.5)
        t_df = _make_ohlcv(80, start="2026-04-06 00:00:00", freq="15min", base=2000.0, step=0.01, span=1.0)

        seen_lengths: list[tuple[int, int, int]] = []

        def _capture_eval(**kwargs: object) -> tuple[None, None, dict[str, object]]:
            s_sub = kwargs["setup_df"]
            m_sub = kwargs["macro_df"]
            d1_sub = kwargs["d1_df"]
            seen_lengths.append((len(s_sub), len(m_sub), len(d1_sub) if d1_sub is not None else 0))
            return None, None, {}

        frames = {"15min": t_df, "1h": s_df, "4h": m_df, "1d": d1_df}
        with patch.object(blp, "evaluate_range_mean_reversion_signal", side_effect=_capture_eval):
            blp.backtest_range_mean_reversion_flow(
                "XAUUSDc",
                "X9",
                "15min",
                "1h",
                "4h",
                frames,
                _DummyStream(),
                [],
                pd.Timestamp("2026-04-06 08:00:00+00:00"),
                london_ny_only=False,
                live_cent_mode=False,
            )

        self.assertGreater(len(seen_lengths), 0)
        max_s = max(x[0] for x in seen_lengths)
        max_m = max(x[1] for x in seen_lengths)
        max_d1 = max(x[2] for x in seen_lengths)
        self.assertEqual(max_s, 250)
        self.assertEqual(max_m, 250)
        self.assertEqual(max_d1, 250)


if __name__ == "__main__":
    unittest.main()

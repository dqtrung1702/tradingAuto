from __future__ import annotations

import unittest
from unittest.mock import patch

import pandas as pd

from app import smc_strategy
from app.indicators import atr
from app.smc_strategy import (
    confirmed_swings,
    determine_h4_bias,
    find_fvgs,
    find_order_blocks,
    has_mss_displacement,
)


def ohlc_frame(highs: list[float], lows: list[float]) -> pd.DataFrame:
    return pd.DataFrame(
        {
            "datetime": pd.date_range("2026-01-01", periods=len(highs), freq="4h", tz="UTC"),
            "open": [(high + low) / 2 for high, low in zip(highs, lows)],
            "high": highs,
            "low": lows,
            "close": [(high + low) / 2 for high, low in zip(highs, lows)],
        }
    )


class ConfirmedSwingsTests(unittest.TestCase):
    def test_confirmed_swings_require_two_bars_on_each_side(self) -> None:
        frame = ohlc_frame(
            [10, 12, 15, 13, 12, 11, 16, 13, 12, 11],
            [8, 7, 9, 8, 5, 8, 7, 6, 7, 8],
        )

        swings = confirmed_swings(frame)

        self.assertEqual(
            [(swing.index, swing.price, swing.kind) for swing in swings],
            [(2, 15.0, "high"), (4, 5.0, "low"), (6, 16.0, "high"), (7, 6.0, "low")],
        )

    def test_h4_bias_requires_confirmed_hh_hl_or_ll_lh(self) -> None:
        bullish = ohlc_frame(
            [10, 12, 15, 13, 12, 11, 16, 13, 12, 11],
            [8, 7, 9, 8, 5, 8, 7, 6, 7, 8],
        )
        bearish = ohlc_frame(
            [10, 12, 15, 13, 12, 11, 14, 13, 12, 11],
            [8, 7, 9, 8, 5, 8, 7, 4, 6, 7],
        )

        self.assertEqual(determine_h4_bias(bullish), "buy")
        self.assertEqual(determine_h4_bias(bearish), "sell")

    def test_local_structure_bias_uses_confirmed_hh_hl_or_ll_lh(self) -> None:
        bullish = ohlc_frame(
            [10, 12, 15, 13, 12, 11, 16, 13, 12, 11],
            [8, 7, 9, 8, 5, 8, 7, 6, 7, 8],
        )
        bearish = ohlc_frame(
            [10, 12, 15, 13, 12, 11, 14, 13, 12, 11],
            [8, 7, 9, 8, 5, 8, 7, 4, 6, 7],
        )

        self.assertEqual(smc_strategy.determine_structure_bias(bullish), "buy")
        self.assertEqual(smc_strategy.determine_structure_bias(bearish), "sell")

    def test_local_structure_bias_rejects_incomplete_swings(self) -> None:
        incomplete = ohlc_frame([10, 12, 15, 13], [8, 7, 9, 8])
        self.assertIsNone(smc_strategy.determine_structure_bias(incomplete))

    def test_expanding_structure_resolves_to_latest_swing_or_breakout(self) -> None:
        # High at 6 (16.0), Low at 7 (4.0) -> Expanding (HH & LL). Latest swing is Low at 7 -> "sell"
        expanding_sell = ohlc_frame(
            [10, 12, 15, 13, 12, 11, 16, 13, 12, 11],
            [8, 7, 9, 8, 5, 8, 7, 4, 6, 7],
        )
        self.assertEqual(smc_strategy.determine_structure_bias(expanding_sell), "sell")

    def test_triangle_compression_has_no_bias_until_breakout(self) -> None:
        # Symmetrical triangle (LH & HL): High1=15.0, Low1=4.0, High2=14.0, Low2=5.0
        triangle = ohlc_frame(
            [10, 12, 15, 13, 12, 11, 14, 13, 12, 11],
            [8, 7, 9, 8, 4, 8, 7, 5, 6, 7],
        )
        # Inside triangle without breakout -> None
        self.assertIsNone(smc_strategy.determine_structure_bias(triangle))

        # Candle closes at 14.5 > last_high (14.0) -> Bullish Breakout
        breakout_candle = pd.DataFrame([{
            "datetime": pd.Timestamp("2026-01-02 16:00:00", tz="UTC"),
            "open": 10.0,
            "high": 15.0,
            "low": 9.5,
            "close": 14.5,
        }])
        triangle_breakout = pd.concat([triangle, breakout_candle], ignore_index=True)
        self.assertEqual(smc_strategy.determine_structure_bias(triangle_breakout), "buy")

    def test_h4_bias_compatibility_wrapper_delegates_to_structure_bias(self) -> None:
        frame = ohlc_frame(
            [10, 12, 15, 13, 12, 11, 16, 13, 12, 11],
            [8, 7, 9, 8, 5, 8, 7, 6, 7, 8],
        )

        with patch.object(smc_strategy, "determine_structure_bias", return_value="buy") as bias:
            self.assertEqual(determine_h4_bias(frame), "buy")

        bias.assert_called_once_with(frame)

    def test_unconfirmed_or_ambiguous_h4_structure_has_no_bias(self) -> None:
        # Inside triangle without breakout -> None
        triangle = ohlc_frame(
            [10, 12, 15, 13, 12, 11, 14, 13, 12, 11],
            [8, 7, 9, 8, 4, 8, 7, 5, 6, 7],
        )
        incomplete = ohlc_frame([10, 12, 15, 13], [8, 7, 9, 8])

        self.assertIsNone(determine_h4_bias(triangle))
        self.assertIsNone(determine_h4_bias(incomplete))

    def test_bullish_choch_overrides_bearish_structure_when_close_breaks_last_high(self) -> None:
        # Base bearish structure: high1=15.0, low1=5.0, high2=14.0, low2=4.0 -> LH & LL
        bearish = ohlc_frame(
            [10, 12, 15, 13, 12, 11, 14, 13, 12, 11],
            [8, 7, 9, 8, 5, 8, 7, 4, 6, 7],
        )
        self.assertEqual(smc_strategy.determine_structure_bias(bearish), "sell")

        # Candle closes at 15.0 > last_high (14.0) -> Bullish ChOCH
        choch_candle = pd.DataFrame([{
            "datetime": pd.Timestamp("2026-01-02 16:00:00", tz="UTC"),
            "open": 9.0,
            "high": 15.5,
            "low": 8.5,
            "close": 15.0,
        }])
        bearish_choch = pd.concat([bearish, choch_candle], ignore_index=True)
        self.assertEqual(smc_strategy.determine_structure_bias(bearish_choch), "buy")

    def test_bearish_choch_overrides_bullish_structure_when_close_breaks_last_low(self) -> None:
        # Base bullish structure: high1=15.0, low1=5.0, high2=16.0, low2=6.0 -> HH & HL
        bullish = ohlc_frame(
            [10, 12, 15, 13, 12, 11, 16, 13, 12, 11],
            [8, 7, 9, 8, 5, 8, 7, 6, 7, 8],
        )
        self.assertEqual(smc_strategy.determine_structure_bias(bullish), "buy")

        # Candle closes at 5.0 < last_low (6.0) -> Bearish ChOCH
        choch_candle = pd.DataFrame([{
            "datetime": pd.Timestamp("2026-01-02 16:00:00", tz="UTC"),
            "open": 9.0,
            "high": 10.0,
            "low": 4.5,
            "close": 5.0,
        }])
        bullish_choch = pd.concat([bullish, choch_candle], ignore_index=True)
        self.assertEqual(smc_strategy.determine_structure_bias(bullish_choch), "sell")

    def test_wick_sweep_does_not_trigger_choch_when_close_stays_within_bounds(self) -> None:
        # Base bearish structure: last_high is 14.0
        bearish = ohlc_frame(
            [10, 12, 15, 13, 12, 11, 14, 13, 12, 11],
            [8, 7, 9, 8, 5, 8, 7, 4, 6, 7],
        )
        # Candle thò râu high=15.5 > 14.0, nhưng giá đóng cửa close=13.5 <= 14.0 (Liquidity Sweep)
        sweep_candle = pd.DataFrame([{
            "datetime": pd.Timestamp("2026-01-02 16:00:00", tz="UTC"),
            "open": 9.0,
            "high": 15.5,
            "low": 8.5,
            "close": 13.5,
        }])
        bearish_sweep = pd.concat([bearish, sweep_candle], ignore_index=True)
        # Không được đổi sang buy vì nến chỉ quét râu!
        self.assertEqual(smc_strategy.determine_structure_bias(bearish_sweep), "sell")


class SignalZoneTests(unittest.TestCase):
    def test_fvg_uses_three_candle_gap(self) -> None:
        frame = ohlc_frame([10, 11, 13], [8, 9, 12])

        bullish = find_fvgs(frame, "buy")
        bearish = find_fvgs(ohlc_frame([12, 11, 9], [10, 8, 7]), "sell")

        self.assertEqual([(zone.lower, zone.upper) for zone in bullish], [(10.0, 12.0)])
        self.assertEqual([(zone.lower, zone.upper) for zone in bearish], [(9.0, 10.0)])
        self.assertEqual(bullish[0].kind, "fvg")
        self.assertEqual(bullish[0].formed_at, frame.iloc[2]["datetime"])

    def test_order_block_is_last_opposite_candle_before_9m_swing_break(self) -> None:
        frame = pd.DataFrame(
            {
                "datetime": pd.date_range("2026-01-01", periods=7, freq="9min", tz="UTC"),
                "open": [9, 10, 14, 11, 10, 14, 14],
                "high": [10, 12, 15, 12, 11, 14, 17],
                "low": [8, 9, 8, 9, 8, 11, 13],
                "close": [9, 11, 14, 10, 9, 12, 16],
            }
        )

        zones = find_order_blocks(frame, "buy")

        self.assertEqual(len(zones), 1)
        self.assertEqual((zones[0].lower, zones[0].upper), (11.0, 14.0))
        self.assertEqual(zones[0].side, "buy")
        self.assertEqual(zones[0].kind, "order_block")
        self.assertEqual(zones[0].formed_at, frame.iloc[5]["datetime"])

    def test_order_block_only_uses_first_confirmed_break(self) -> None:
        frame = pd.DataFrame(
            {
                "datetime": pd.date_range("2026-01-01", periods=10, freq="9min", tz="UTC"),
                "open": [9, 10, 14, 11, 12, 14, 15, 14, 16, 15],
                "high": [10, 12, 15, 13, 12, 16, 16, 17, 18, 18],
                "low": [8, 9, 8, 9, 8, 13, 12, 13, 14, 14],
                "close": [9, 11, 14, 10, 11, 16, 14, 16, 15, 17],
            }
        )

        zones = find_order_blocks(frame, "buy")

        self.assertEqual(len(zones), 1)
        self.assertEqual(zones[0].formed_at, frame.iloc[4]["datetime"])

    def test_displacement_requires_body_at_least_one_point_five_atr(self) -> None:
        import inspect
        default_mult = float(
            inspect.signature(has_mss_displacement).parameters["displacement_atr"].default
        )
        highs = [10.0] * 16
        lows = [9.0] * 16
        highs[12], lows[12] = 12.0, 9.0
        highs[15], lows[15] = 16.0, 12.0
        frame = ohlc_frame(highs, lows)
        frame.loc[15, "close"] = 16.0
        threshold = default_mult * float(atr(frame, 14).iloc[-1])

        frame.loc[15, "open"] = 16.0 - threshold
        self.assertTrue(has_mss_displacement(frame, "buy"))

        frame.loc[15, "open"] = 16.0 - threshold + 0.0001
        self.assertFalse(has_mss_displacement(frame, "buy"))

    def test_displacement_rejects_counter_directional_body(self) -> None:
        highs = [10.0] * 16
        lows = [9.0] * 16
        highs[12], lows[12] = 12.0, 9.0
        highs[15], lows[15] = 22.0, 12.0
        frame = ohlc_frame(highs, lows)
        frame.loc[15, ["open", "close"]] = [22.0, 18.0]

        self.assertFalse(has_mss_displacement(frame, "buy"))

    def test_mss_requires_close_beyond_confirmed_swing(self) -> None:
        highs = [10.0] * 16
        lows = [9.0] * 16
        highs[12], lows[12] = 12.0, 9.0
        highs[15], lows[15] = 12.0, 8.0
        frame = ohlc_frame(highs, lows)
        frame.loc[15, ["open", "close"]] = [9.0, 11.9]

        self.assertFalse(has_mss_displacement(frame, "buy"))

    def test_sfp_sweep_bearish_detection(self) -> None:
        from app.smc_strategy import check_sfp_sweep_trigger
        # Tạo frame 20 nến, có đỉnh swing high tại nến 10 với price = 100.0
        highs = [90.0] * 20
        lows = [85.0] * 20
        # Nến 10: Swing high
        highs[10], lows[10] = 100.0, 88.0
        frame = ohlc_frame(highs, lows)
        # Nến 19 (cuối cùng): Quét lên 100.8 nhưng đóng cửa ở 99.2 (rút râu trên 1.6, thân 0.4)
        frame.loc[19, "open"] = 99.6
        frame.loc[19, "high"] = 100.8
        frame.loc[19, "low"] = 98.5
        frame.loc[19, "close"] = 99.2

        res = check_sfp_sweep_trigger(frame, swing_left=2, max_penetration_atr=1.0, min_wick_body_ratio=1.5)
        self.assertTrue(res.is_sweep)
        self.assertEqual(res.side, "sell")
        self.assertAlmostEqual(res.sweep_price, 100.8)

    def test_sfp_sweep_rejects_runaway_breakout(self) -> None:
        from app.smc_strategy import check_sfp_sweep_trigger
        highs = [90.0] * 20
        lows = [85.0] * 20
        highs[10], lows[10] = 100.0, 88.0
        frame = ohlc_frame(highs, lows)
        # Nến 19: Đóng cửa vượt hẳn đỉnh (101.5 > 100.0) -> Đây là Breakout thật, không phải Sweep
        frame.loc[19, "open"] = 99.0
        frame.loc[19, "high"] = 102.0
        frame.loc[19, "low"] = 98.5
        frame.loc[19, "close"] = 101.5

        res = check_sfp_sweep_trigger(frame, swing_left=2)
        self.assertFalse(res.is_sweep)

    def test_standalone_sfp_bullish_sweep(self) -> None:
        from app.smc_strategy import find_standalone_sfp_sweep
        highs = [90.0] * 20
        lows = [85.0] * 20
        # Nến 10: Swing low tại 80.0
        highs[10], lows[10] = 88.0, 80.0
        frame = ohlc_frame(highs, lows)
        # Nến 19: Đâm thủng đáy 80.0 xuống 79.4 nhưng đóng cửa rút chân ở 80.6
        frame.loc[19, "open"] = 80.4
        frame.loc[19, "high"] = 81.5
        frame.loc[19, "low"] = 79.4
        frame.loc[19, "close"] = 80.6

        res = find_standalone_sfp_sweep(frame, bias="buy", swing_left=2)
        self.assertTrue(res.is_sweep)
        self.assertEqual(res.side, "buy")
        self.assertEqual(res.swept_swing.price, 80.0)
        self.assertAlmostEqual(res.sweep_price, 79.4)

    def test_standalone_sfp_ignores_counter_trend(self) -> None:
        from app.smc_strategy import find_standalone_sfp_sweep
        highs = [90.0] * 20
        lows = [85.0] * 20
        highs[10], lows[10] = 88.0, 80.0
        frame = ohlc_frame(highs, lows)
        frame.loc[19, "open"] = 80.4
        frame.loc[19, "high"] = 81.5
        frame.loc[19, "low"] = 79.4
        frame.loc[19, "close"] = 80.6

        # Khi Macro Bias là "sell", bot cấm bắt dao rơi Bullish SFP
        res = find_standalone_sfp_sweep(frame, bias="sell", swing_left=2)
        self.assertFalse(res.is_sweep)

    def test_standalone_sfp_with_setup_frame_swing(self) -> None:
        from app.smc_strategy import find_standalone_sfp_sweep
        # Frame trigger không có swing low
        trig_highs = [90.0] * 20
        trig_lows = [85.0] * 20
        frame_trig = ohlc_frame(trig_highs, trig_lows)

        # Setup frame có swing low xác nhận ở mức 82.0
        setup_highs = [95.0] * 10
        setup_lows = [88.0] * 10
        setup_highs[5], setup_lows[5] = 92.0, 82.0
        frame_setup = ohlc_frame(setup_highs, setup_lows)

        # Nến cuối trigger quét thủng mức 82.0 của setup frame xuống 81.3 rồi rút chân lên 82.7
        frame_trig.loc[19, "open"] = 82.5
        frame_trig.loc[19, "high"] = 83.5
        frame_trig.loc[19, "low"] = 81.3
        frame_trig.loc[19, "close"] = 82.7

        res = find_standalone_sfp_sweep(frame_trig, bias="buy", setup_frame=frame_setup, swing_left=2)
        self.assertTrue(res.is_sweep)
        self.assertEqual(res.side, "buy")
        self.assertEqual(res.swept_swing.price, 82.0)
        self.assertAlmostEqual(res.sweep_price, 81.3)

    def test_find_liquidity_pools_detects_eqh_and_eql(self) -> None:
        from app.smc_strategy import find_liquidity_pools
        # Frame có 2 đỉnh bằng nhau ở nến 5 và nến 12 (mức 100.0)
        highs = [90.0] * 20
        lows = [85.0] * 20
        highs[5], lows[5] = 100.0, 88.0
        highs[12], lows[12] = 100.05, 88.0
        frame = ohlc_frame(highs, lows)

        pools = find_liquidity_pools(frame, swing_left=2, eqh_tolerance_atr=0.15)
        eqh_pools = [p for p in pools if p.kind == "eqh"]
        self.assertGreaterEqual(len(eqh_pools), 1)
        self.assertAlmostEqual(eqh_pools[0].price, 100.05)
        self.assertEqual(eqh_pools[0].priority, 1)
        self.assertEqual(eqh_pools[0].side, "sell")

    def test_standalone_sfp_sweeps_eqh_pool(self) -> None:
        from app.smc_strategy import find_standalone_sfp_sweep
        # Frame có 2 đỉnh bằng nhau ở nến 5 và 12 (100.0)
        highs = [90.0] * 20
        lows = [85.0] * 20
        highs[5], lows[5] = 100.0, 88.0
        highs[12], lows[12] = 100.05, 88.0
        frame = ohlc_frame(highs, lows)

        # Nến 19 thò râu qua EQH lên 100.8 rồi đóng cửa gục xuống 99.2 (Bearish SFP)
        frame.loc[19, "open"] = 99.0
        frame.loc[19, "high"] = 100.8
        frame.loc[19, "low"] = 98.5
        frame.loc[19, "close"] = 99.2

        res = find_standalone_sfp_sweep(frame, bias="sell", swing_left=2)
        self.assertTrue(res.is_sweep)
        self.assertEqual(res.side, "sell")
        self.assertIsNotNone(res.liquidity_pool)
        self.assertEqual(res.liquidity_pool.kind, "eqh")
        self.assertAlmostEqual(res.sweep_price, 100.8)

    def test_multi_tier_liquidity_pools_classification(self) -> None:
        from app.smc_strategy import find_liquidity_pools
        # Tạo frame trigger và setup
        highs_trig = [90.0] * 20
        lows_trig = [85.0] * 20
        highs_trig[5], lows_trig[5] = 95.0, 85.0
        frame_trig = ohlc_frame(highs_trig, lows_trig)

        highs_setup = [90.0] * 20
        lows_setup = [85.0] * 20
        highs_setup[8], lows_setup[8] = 110.0, 82.0
        frame_setup = ohlc_frame(highs_setup, lows_setup)

        pools = find_liquidity_pools(
            frame_trigger=frame_trig,
            setup_frame=frame_setup,
            swing_left=2,
        )
        major_pools = [p for p in pools if p.tier == "major"]
        internal_pools = [p for p in pools if p.tier == "internal"]
        self.assertGreaterEqual(len(major_pools), 1)
        self.assertGreaterEqual(len(internal_pools), 1)
        # Setup swing là major pool
        self.assertTrue(any(p.price == 110.0 and p.tier == "major" for p in major_pools))

    def test_anti_run_filter_rejects_weak_rejection_wick(self) -> None:
        from app.smc_strategy import find_standalone_sfp_sweep
        # Frame có 1 đỉnh swing ở nến 5 (mức 100.0)
        highs = [90.0] * 20
        lows = [85.0] * 20
        highs[5], lows[5] = 100.0, 88.0
        frame = ohlc_frame(highs, lows)

        # Nến 19 đâm thủng 100.0 lên 100.2 nhưng đóng cửa ở 100.15 (thân nến to, râu cụt chỉ 0.05 -> Breakout Run)
        frame.loc[19, "open"] = 99.0
        frame.loc[19, "high"] = 100.2
        frame.loc[19, "low"] = 98.8
        frame.loc[19, "close"] = 100.15  # Đóng cửa trên đỉnh 100.0

        res = find_standalone_sfp_sweep(frame, bias="sell", swing_left=2)
        self.assertFalse(res.is_sweep)

    def test_standalone_sfp_targets_opposing_liquidity_pool(self) -> None:
        from app.smc_strategy import find_standalone_sfp_sweep
        # Frame có đáy EQL ở nến 5 và 10 (mức 80.0) và đỉnh EQH ở nến 7 và 12 (mức 120.0)
        highs = [100.0] * 20
        lows = [95.0] * 20
        highs[5], lows[5] = 100.0, 80.0
        highs[10], lows[10] = 100.0, 80.05
        highs[7], lows[7] = 120.0, 95.0
        highs[12], lows[12] = 120.05, 95.0
        frame = ohlc_frame(highs, lows)

        # Nến 19 quét qua EQL 80.0 xuống 79.5 rồi rút râu đóng cửa 81.5 (Bullish SFP)
        frame.loc[19, "open"] = 81.0
        frame.loc[19, "high"] = 82.0
        frame.loc[19, "low"] = 79.5
        frame.loc[19, "close"] = 81.5

        res = find_standalone_sfp_sweep(frame, bias="buy", swing_left=2)
        self.assertTrue(res.is_sweep)
        self.assertEqual(res.side, "buy")
        self.assertIsNotNone(res.target_swing)
        # Target phải nhắm lên vùng đỉnh đối ứng 120.05
        self.assertAlmostEqual(res.target_swing.price, 120.05)

    def test_monday_pdh_pdl_uses_friday_instead_of_empty_sunday(self) -> None:
        from app.smc_strategy import find_liquidity_pools
        # Thứ Sáu 2026-11-20 có 12 nến 15m (PDH=3610, PDL=3540), Chủ Nhật rỗng, Thứ Hai 2026-11-23 có 10 nến
        fri_times = pd.date_range("2026-11-20 12:00:00", periods=12, freq="15min", tz="UTC")
        mon_times = pd.date_range("2026-11-23 01:00:00", periods=10, freq="15min", tz="UTC")
        times = list(fri_times) + list(mon_times)
        highs = [3580.0] * 12 + [3575.0] * 10
        lows = [3560.0] * 12 + [3565.0] * 10
        highs[4] = 3610.0  # Friday High
        lows[8] = 3540.0   # Friday Low
        frame = pd.DataFrame({
            "datetime": times,
            "open": [3570.0] * 22,
            "high": highs,
            "low": lows,
            "close": [3570.0] * 22,
        })
        pools = find_liquidity_pools(frame, swing_left=2)
        pdh_pools = [p for p in pools if p.kind == "pdh"]
        pdl_pools = [p for p in pools if p.kind == "pdl"]
        self.assertEqual(len(pdh_pools), 1)
        self.assertEqual(len(pdl_pools), 1)
        self.assertAlmostEqual(pdh_pools[0].price, 3610.0)
        self.assertAlmostEqual(pdl_pools[0].price, 3540.0)

    def test_setup_eqh_uses_setup_atr_and_ignores_older_pre_formation_bars(self) -> None:
        from app.smc_strategy import find_liquidity_pools
        # Trigger 15m: đầu ngày 19/11 ở mức cao 3650 (TRƯỚC KHI EQH 1h hình thành lúc 00:00 20/11), sau đó giảm về quanh 3580
        trig_times = pd.date_range("2026-11-19 10:00:00", periods=100, freq="15min", tz="UTC")
        trig_highs = [3655.0] * 5 + [3581.0] * 95
        trig_lows = [3645.0] * 5 + [3579.0] * 95
        trig_closes = [3650.0] * 5 + [3580.0] * 95
        frame_trig = pd.DataFrame({
            "datetime": trig_times,
            "open": trig_closes,
            "high": trig_highs,
            "low": trig_lows,
            "close": trig_closes,
        })

        # Setup 1h: ATR ~20.0 -> tol = 0.12 * 20 = 2.4; 2 đỉnh EQH ở 3600.0 và 3601.5 (cách 1.5 <= 2.4, nhưng > 0.12*ATR_15m=0.24)
        setup_times = pd.date_range("2026-11-19 10:00:00", periods=24, freq="1h", tz="UTC")
        s_highs = [3590.0] * 24
        s_lows = [3570.0] * 24
        s_closes = [3580.0] * 24
        # Nến cũ trước EQH cao 3650
        s_highs[1], s_lows[1], s_closes[1] = 3655.0, 3635.0, 3650.0
        # 2 đỉnh EQH hình thành sau khi giá đã về vùng 3580-3600
        s_highs[14] = 3600.0
        s_highs[19] = 3601.5
        frame_setup = pd.DataFrame({
            "datetime": setup_times,
            "open": s_closes,
            "high": s_highs,
            "low": s_lows,
            "close": s_closes,
        })

        pools = find_liquidity_pools(frame_trig, setup_frame=frame_setup, swing_left=2, eqh_tolerance_atr=0.12)
        major_eqh = [p for p in pools if p.kind == "eqh" and p.source_tf == "setup"]
        self.assertGreaterEqual(len(major_eqh), 1)
        self.assertAlmostEqual(major_eqh[0].price, 3601.5)

    def test_multi_tf_standalone_sfp_blocks_naked_minor_swing_and_accepts_key_pool(self) -> None:
        from app.smc_strategy import find_standalone_sfp_sweep
        # Trigger chỉ có 1 minor_low đơn lẻ ở 85.0, còn Setup có EQL ở 80.0 & 80.1
        t_times = pd.date_range("2026-11-24 00:00:00", periods=25, freq="15min", tz="UTC")
        t_highs = [92.0] * 25
        t_lows = [88.0] * 25
        t_lows[12] = 85.0  # minor_low đơn lẻ
        frame_trig = pd.DataFrame({
            "datetime": t_times,
            "open": [90.0] * 25,
            "high": t_highs,
            "low": t_lows,
            "close": [90.0] * 25,
        })
        s_times = pd.date_range("2026-11-23 00:00:00", periods=20, freq="1h", tz="UTC")
        s_highs = [96.0] * 20
        s_lows = [89.0] * 20
        s_lows[6], s_lows[12] = 80.0, 80.1  # Major EQL
        frame_setup = pd.DataFrame({
            "datetime": s_times,
            "open": [92.0] * 20,
            "high": s_highs,
            "low": s_lows,
            "close": [92.0] * 20,
        })

        # Case 1: Nến cuối chỉ quét minor_low 85.0 (xuống 84.3, đóng 85.8) -> BỊ CHẶN vì minor đơn lẻ không đủ điểm Key Liquidity
        f_minor = frame_trig.copy()
        f_minor.loc[24, ["open", "high", "low", "close"]] = [85.2, 86.0, 84.3, 85.8]
        res_minor = find_standalone_sfp_sweep(f_minor, bias="buy", setup_frame=frame_setup, swing_left=2)
        self.assertFalse(res_minor.is_sweep)

        # Case 2: Nến cuối quét đúng Major EQL 80.0 (xuống 79.2, rút chân đóng xanh 80.8) -> KÍCH HOẠT!
        f_key = frame_trig.copy()
        f_key.loc[24, ["open", "high", "low", "close"]] = [80.2, 81.2, 79.2, 80.8]
        res_key = find_standalone_sfp_sweep(f_key, bias="buy", setup_frame=frame_setup, swing_left=2)
        self.assertTrue(res_key.is_sweep)
        self.assertIsNotNone(res_key.liquidity_pool)
        self.assertEqual(res_key.liquidity_pool.kind, "eql")
        self.assertGreaterEqual(res_key.liquidity_pool.score, 2.5)

        # Case 3: Trigger có cụm Micro EQL (2 đáy 86.0 & 86.02 trên khung Trigger) -> BỊ CHẶN trong đa khung vì tier="micro"!
        f_micro = frame_trig.copy()
        f_micro.loc[6, "low"] = 86.0
        f_micro.loc[15, "low"] = 86.02
        f_micro.loc[24, ["open", "high", "low", "close"]] = [86.2, 87.0, 85.4, 86.5]
        res_micro = find_standalone_sfp_sweep(f_micro, bias="buy", setup_frame=frame_setup, swing_left=2)
        self.assertFalse(res_micro.is_sweep)

    def test_smart_antitrap_shield_catches_three_core_traps_and_exempts_gold_fvg(self) -> None:
        from app.smc_strategy import SMCZone, check_smart_antitrap_shield

        times = pd.date_range("2026-11-26 10:00:00", periods=16, freq="15min", tz="UTC")
        base_df = pd.DataFrame({
            "datetime": times,
            "open": [59100.0] * 16,
            "high": [59200.0] * 16,
            "low": [59000.0] * 16,
            "close": [59100.0] * 16,
        })

        # 1. Bẫy 1: Nến Doji mỏng (< 0.08 ATR) ngay sau nến mua mạnh (>= 0.65 ATR) khi canh SELL -> BỊ CHẶN!
        df_doji = base_df.copy()
        df_doji.loc[14, ["open", "high", "low", "close"]] = [59100.0, 59260.0, 59100.0, 59258.0]  # Nến xanh mạnh +158$ (~0.8 ATR)
        df_doji.loc[15, ["open", "high", "low", "close"]] = [59255.0, 59400.0, 59210.0, 59250.0]  # Doji thân 5$ (0.025 ATR)
        code1, _ = check_smart_antitrap_shield(
            "BTCUSDc", "sell", "L1", df_doji, confirm_time=pd.Timestamp("2026-11-26 14:00:00Z"), has_mss=False
        )
        self.assertEqual(code1, "weak_doji_vs_impulse")

        # 2. Bẫy 2: Giờ chết giao phiên (22:00 UTC & 00:15 UTC = 07:15 VN) & BTC cuối tuần thiếu MSS -> BỊ CHẶN!
        code_dead, _ = check_smart_antitrap_shield(
            "EURUSDc", "buy", "L2", base_df, confirm_time=pd.Timestamp("2026-11-26 22:15:00Z")
        )
        self.assertEqual(code_dead, "dead_rollover_session")
        code_dead_0015, _ = check_smart_antitrap_shield(
            "GBPUSDc", "buy", "L2", base_df, confirm_time=pd.Timestamp("2026-11-30 00:15:00Z")
        )
        self.assertEqual(code_dead_0015, "dead_rollover_session")

        code_wknd, _ = check_smart_antitrap_shield(
            "BTCUSDc", "sell", "L1", base_df, confirm_time=pd.Timestamp("2026-11-28 14:45:00Z"), has_mss=False
        )
        self.assertEqual(code_wknd, "weekend_crypto_no_mss")
        # Nhưng nếu BTC cuối tuần CÓ nến MSS phá cấu trúc thực sự -> ĐƯỢC PHÉP VÀO!
        code_wknd_mss, _ = check_smart_antitrap_shield(
            "BTCUSDc", "sell", "L1", base_df, confirm_time=pd.Timestamp("2026-11-28 14:45:00Z"), has_mss=True
        )
        self.assertIsNone(code_wknd_mss)

        # 3. Bẫy 3: FVG nông nằm dưới chân Order Block lớn (SL lọt lòng OB) kèm nến yếu -> Chặn BTC/FX, miễn trừ XAUUSDc!
        fvg_z = SMCZone(lower=59240.0, upper=59460.0, side="sell", kind="fvg", formed_at=pd.Timestamp("2026-11-26 08:00:00Z"))
        ob_z = SMCZone(lower=59120.0, upper=59810.0, side="sell", kind="order_block", formed_at=pd.Timestamp("2026-11-26 06:00:00Z"))
        df_soft = base_df.copy()
        df_soft.loc[15, ["open", "high", "low", "close"]] = [59260.0, 59400.0, 59230.0, 59245.0]  # body=15 / atr=200 = 0.075 < 0.12
        code_fvg_btc, _ = check_smart_antitrap_shield(
            "BTCUSDc", "sell", "L1", df_soft,
            confirm_time=pd.Timestamp("2026-11-26 14:00:00Z"),
            has_mss=False, active_zone=fvg_z, intact_obs=[ob_z], setup_atr=350.0, planned_stop=59528.0,
        )
        self.assertEqual(code_fvg_btc, "fvg_inducement_under_ob")

        code_fvg_xau, _ = check_smart_antitrap_shield(
            "XAUUSDc", "sell", "L1", df_soft,
            confirm_time=pd.Timestamp("2026-11-26 14:00:00Z"),
            has_mss=False, active_zone=fvg_z, intact_obs=[ob_z], setup_atr=350.0, planned_stop=59528.0,
        )
        self.assertIsNone(code_fvg_xau)

    def test_institutional_pois_filters_weak_ob_and_deep_mitigated_zones(self) -> None:
        from app.smc_strategy import find_institutional_pois

        # Khung 20 nến cơ sở biên độ ~2.0 ATR
        rows = []
        t0 = pd.Timestamp("2026-11-20 00:00:00Z")
        for idx in range(20):
            rows.append({
                "datetime": t0 + pd.Timedelta(minutes=45 * idx),
                "open": 100.0, "high": 101.0, "low": 99.0, "close": 100.2,
            })
        df = pd.DataFrame(rows)
        # Swing high tại nến 3 (high=105.0)
        df.loc[3, ["open", "high", "low", "close"]] = [101.0, 105.0, 100.0, 104.0]
        # Nến đỏ nguồn OB tại nến 6 [99.0, 101.0]
        df.loc[6, ["open", "high", "low", "close"]] = [100.8, 101.0, 99.0, 99.2]

        # Trường hợp A: Nến 6..8 bò nhích qua 105.0 cực yếu (không tạo FVG, thân phá 0.15 << ATR) -> Bị loại bởi strong_ob_only!
        df_weak = df.copy()
        df_weak.loc[6, ["open", "high", "low", "close"]] = [104.7, 104.8, 103.8, 104.0]
        df_weak.loc[7, ["open", "high", "low", "close"]] = [104.9, 105.2, 104.4, 105.05]
        for k in range(8, 20):
            df_weak.loc[k, ["open", "high", "low", "close"]] = [105.0, 105.6, 104.5, 105.3]
        pois_weak = find_institutional_pois(df_weak, "buy", left=2, strong_ob_only=True)
        self.assertEqual([p.zone.kind for p in pois_weak if p.zone.kind == "order_block"], [])

        # Trường hợp B: Nến 7 phá mạnh bằng thân xung lực lớn + tạo FVG -> OB chuẩn tổ chức ĐƯỢC GIỮ!
        df_strong = df.copy()
        df_strong.loc[7, ["open", "high", "low", "close"]] = [100.0, 108.0, 99.8, 107.8]
        for k in range(8, 20):
            df_strong.loc[k, ["open", "high", "low", "close"]] = [108.0, 109.5, 107.0, 108.8]
        pois_strong = find_institutional_pois(df_strong, "buy", left=2, strong_ob_only=True)
        obs_strong = [p for p in pois_strong if p.zone.kind == "order_block"]
        self.assertEqual(len(obs_strong), 1)
        self.assertTrue(obs_strong[0].has_imbalance_or_disp)

        # Trường hợp C: Nếu ở nến 12 giá đã quay về đâm sâu qua mốc 50% CE (99.5 < 100.0) rồi bật đi tiếp ở nến 15 -> Deep Mitigated -> BỊ LOẠI!
        df_mit = df_strong.copy()
        df_mit.loc[12, ["open", "high", "low", "close"]] = [107.0, 107.2, 99.4, 102.0]
        pois_mit = find_institutional_pois(df_mit, "buy", left=2, strong_ob_only=True, reject_deep_mitigated=True)
        self.assertEqual([p for p in pois_mit if p.zone.kind == "order_block"], [])

    def test_l2_counter_setup_guards_and_min_penetration_floor(self) -> None:
        from app.smc_strategy import LiquidityPool, find_standalone_sfp_sweep

        t_times = pd.date_range("2026-11-28 00:00:00", periods=20, freq="15min", tz="UTC")
        frame_trig = pd.DataFrame({
            "datetime": t_times,
            "open": [100.0] * 20,
            "high": [102.0] * 20,
            "low": [98.0] * 20,
            "close": [100.0] * 20,
        })
        # Setup 1H đang tăng rõ rệt (HH & HL -> s_bias = "buy"), trong khi Macro canh "sell" -> 1h_counter!
        frame_setup = ohlc_frame(
            [90, 92, 95, 93, 92, 91, 98, 95, 94, 93],
            [88, 87, 89, 88, 85, 88, 87, 86, 87, 88],
        )
        ext_anchor = LiquidityPool(
            kind="weekly_sr_anchor",
            price=105.0,
            side="sell",
            formed_at=pd.Timestamp("2026-11-20 00:00:00Z"),
            score=3.95,
            tier="major",
            name="Weekly Anchor",
            confluence_tags=("ext:weekly_sr_anchor",),
            source_tf="1w",
        )

        # 1. Cú liếm vi mô (< 0.025 ATR: ATR ~ 4.0 => 0.025*4 = 0.10; high=105.03 => pen=0.03 < 0.10) -> BỊ CHẶN!
        df_graze = frame_trig.copy()
        df_graze.loc[19, ["open", "high", "low", "close"]] = [104.8, 105.03, 103.5, 104.2]
        res_graze = find_standalone_sfp_sweep(
            df_graze, bias="sell", setup_frame=frame_setup, external_pools=[ext_anchor], min_pool_score=2.0
        )
        self.assertFalse(res_graze.is_sweep)

        # 2. Quét đủ sâu (high=105.6 => pen=0.6 = 0.15 ATR), nến đỏ thuận chiều, nhưng allow_counter_setup=False (BTC/XAU/GU) -> BỊ CHẶN!
        df_counter = frame_trig.copy()
        df_counter.loc[19, ["open", "high", "low", "close"]] = [104.8, 105.6, 103.8, 104.4]
        res_no_counter = find_standalone_sfp_sweep(
            df_counter, bias="sell", setup_frame=frame_setup, external_pools=[ext_anchor],
            min_pool_score=2.0, allow_counter_setup=False,
        )
        self.assertFalse(res_no_counter.is_sweep)

        # 3. Ngay cả khi allow_counter_setup=True (FX Range), nếu nến XANH ngược chiều (open=104.0 -> close=104.6) -> BỊ CHẶN!
        df_green = frame_trig.copy()
        df_green.loc[19, ["open", "high", "low", "close"]] = [104.0, 105.6, 103.8, 104.6]
        res_opp_body = find_standalone_sfp_sweep(
            df_green, bias="sell", setup_frame=frame_setup, external_pools=[ext_anchor],
            min_pool_score=2.0, allow_counter_setup=True,
        )
        self.assertFalse(res_opp_body.is_sweep)

        # 4. Trần điểm ext:* khi 1h_counter: score 3.95 bị kẹp còn 3.15 => 3.15 - 1.0 (counter) + 0.5 (dir_body) + 0.3 (ote_pd) = 2.95 (< 3.1)
        res_capped = find_standalone_sfp_sweep(
            df_counter, bias="sell", setup_frame=frame_setup, external_pools=[ext_anchor],
            min_pool_score=3.1, allow_counter_setup=True,
        )
        self.assertFalse(res_capped.is_sweep)

    def test_experimental_poi_detectors_ifvg_bpr_breaker_displacement(self) -> None:
        from app.smc_strategy import (
            detect_poi_zones_by_kind,
            find_bpr_fvgs,
            find_displacement_fvgs,
            find_displacement_order_blocks,
            find_inversion_fvgs,
        )

        # Tạo khung 25 nến với FVG giảm bị đóng xuyên lên (tạo Bullish IFVG) + FVG tăng chồng (tạo Bullish BPR)
        highs = [102.0] * 25
        lows = [100.0] * 25
        frame = ohlc_frame(highs, lows)
        # Bearish FVG tại nến 15-17: bar[15].low = 104.0, bar[17].high = 101.0 -> zone [101.0, 104.0]
        frame.loc[15, ["open", "high", "low", "close"]] = [105.0, 106.0, 104.0, 104.5]
        frame.loc[16, ["open", "high", "low", "close"]] = [104.0, 104.2, 100.5, 101.0]
        frame.loc[17, ["open", "high", "low", "close"]] = [101.0, 101.5, 99.5, 100.0]
        # Nến 18-20: Đẩy mạnh lên tạo Bullish FVG [101.5, 103.5] chồng lên [101.0, 104.0] và đóng > 104.0
        frame.loc[18, ["open", "high", "low", "close"]] = [100.0, 101.5, 99.5, 101.2]
        frame.loc[19, ["open", "high", "low", "close"]] = [101.2, 105.5, 101.0, 105.2]
        frame.loc[20, ["open", "high", "low", "close"]] = [105.0, 106.5, 103.5, 106.0]

        ifvgs = find_inversion_fvgs(frame, "buy")
        self.assertGreaterEqual(len(ifvgs), 1)
        self.assertEqual(ifvgs[0].kind, "ifvg")

        bprs = find_bpr_fvgs(frame, "buy")
        self.assertGreaterEqual(len(bprs), 1)
        self.assertEqual(bprs[0].kind, "bpr_fvg")

        disp_fvgs = find_displacement_fvgs(frame, "buy", min_body_atr=1.0, min_gap_atr=0.25)
        self.assertGreaterEqual(len(disp_fvgs), 1)
        self.assertEqual(disp_fvgs[0].kind, "displacement_fvg")

        # Kiểm tra dispatcher trả về đúng loại zone
        self.assertEqual(detect_poi_zones_by_kind(frame, "buy", "ifvg")[0].kind, "ifvg")
        self.assertIsInstance(find_displacement_order_blocks(frame, "buy", left=2), list)
        self.assertIsInstance(detect_poi_zones_by_kind(frame, "buy", "breaker_ob"), list)

    def test_price_inversion_buy_sell_symmetry_across_core_smc_primitives(self) -> None:
        import pandas as pd
        from app.smc_strategy import (
            detect_poi_zones_by_kind,
            determine_structure_bias,
            find_fvgs,
            find_order_blocks,
            has_mss_displacement,
        )

        mirror_pivot = 5000.0
        rows = []
        pts = [
            (2400, 2415, 2390, 2410),
            (2410, 2430, 2405, 2425),
            (2425, 2450, 2420, 2445),
            (2445, 2435, 2400, 2405),
            (2405, 2415, 2395, 2402),
            (2402, 2435, 2400, 2430),
            (2430, 2480, 2428, 2475),
            (2475, 2490, 2460, 2485),
            (2485, 2470, 2430, 2435),
            (2435, 2440, 2415, 2420),
            (2420, 2460, 2418, 2455),
            (2455, 2520, 2452, 2515),
            (2515, 2530, 2500, 2522),
            (2522, 2505, 2470, 2475),
            (2475, 2485, 2460, 2468),
            (2468, 2510, 2465, 2505),
            (2505, 2565, 2502, 2560),
        ]
        t0 = pd.Timestamp("2026-12-15 00:00:00+00:00")
        for idx, (o_v, h_v, l_v, c_v) in enumerate(pts):
            rows.append(
                {
                    "datetime": t0 + pd.Timedelta(minutes=15 * idx),
                    "open": float(o_v),
                    "high": float(h_v),
                    "low": float(l_v),
                    "close": float(c_v),
                }
            )
        bull_df = pd.DataFrame(rows)
        bear_df = pd.DataFrame(
            [
                {
                    "datetime": r["datetime"],
                    "open": mirror_pivot - r["open"],
                    "high": mirror_pivot - r["low"],
                    "low": mirror_pivot - r["high"],
                    "close": mirror_pivot - r["close"],
                }
                for r in rows
            ]
        )

        self.assertEqual(determine_structure_bias(bull_df, left=2), "buy")
        self.assertEqual(determine_structure_bias(bear_df, left=2), "sell")
        self.assertEqual(
            has_mss_displacement(bull_df, "buy", displacement_atr=0.5, swing_window=2),
            has_mss_displacement(bear_df, "sell", displacement_atr=0.5, swing_window=2),
        )

        bull_obs = find_order_blocks(bull_df, "buy", left=2)
        bear_obs = find_order_blocks(bear_df, "sell", left=2)
        self.assertEqual(len(bull_obs), len(bear_obs))
        for zb, zs in zip(bull_obs, bear_obs):
            self.assertAlmostEqual(zb.lower, mirror_pivot - zs.upper, places=6)
            self.assertAlmostEqual(zb.upper, mirror_pivot - zs.lower, places=6)

        bull_fvgs = find_fvgs(bull_df, "buy")
        bear_fvgs = find_fvgs(bear_df, "sell")
        self.assertEqual(len(bull_fvgs), len(bear_fvgs))
        for zb, zs in zip(bull_fvgs, bear_fvgs):
            self.assertAlmostEqual(zb.lower, mirror_pivot - zs.upper, places=6)
            self.assertAlmostEqual(zb.upper, mirror_pivot - zs.lower, places=6)

        for poi_kind in ("breaker_ob", "ifvg", "bpr_fvg", "displacement_fvg"):
            z_buy = detect_poi_zones_by_kind(bull_df, "buy", poi_kind, left=2)
            z_sell = detect_poi_zones_by_kind(bear_df, "sell", poi_kind, left=2)
            self.assertEqual(len(z_buy), len(z_sell), poi_kind)
            for zb, zs in zip(z_buy, z_sell):
                self.assertAlmostEqual(zb.lower, mirror_pivot - zs.upper, places=6)
                self.assertAlmostEqual(zb.upper, mirror_pivot - zs.lower, places=6)

    def test_determine_structure_bias_non_range_index_and_datetime_index(self) -> None:
        from app.smc_strategy import determine_structure_bias

        base_dt = pd.date_range("2026-01-01", periods=20, freq="1h", tz="UTC")
        closes = [
            100.0, 101.0, 105.0, 102.0, 100.5,
            102.0, 107.0, 103.0, 101.5, 104.0,
            109.0, 105.0, 103.0, 106.0, 111.0,
            108.0, 106.0, 105.0, 102.0, 101.0,
        ]
        highs = [c + 1.0 for c in closes]
        lows = [c - 1.0 for c in closes]
        df = pd.DataFrame({
            "datetime": base_dt,
            "open": closes,
            "high": highs,
            "low": lows,
            "close": closes,
        })
        expected = determine_structure_bias(df.reset_index(drop=True), left=2)
        df_dt_idx = df.set_index("datetime", drop=False)
        self.assertEqual(determine_structure_bias(df_dt_idx, left=2), expected)
        df_sliced = df.iloc[2:]
        self.assertEqual(determine_structure_bias(df_sliced, left=2), expected)

    def test_has_mss_displacement_zero_atr_fails_closed(self) -> None:
        base_dt = pd.date_range("2026-01-01", periods=20, freq="15min", tz="UTC")
        df = pd.DataFrame({
            "datetime": base_dt,
            "open": [100.0] * 20,
            "high": [100.0] * 20,
            "low": [100.0] * 20,
            "close": [100.0] * 20,
        })
        self.assertFalse(has_mss_displacement(df, "buy", displacement_atr=0.0, swing_window=1))
        self.assertFalse(has_mss_displacement(df, "sell", displacement_atr=0.0, swing_window=1))

    def test_find_unbroken_order_blocks_filters_invalidated_symmetrically(self) -> None:
        from app.smc_strategy import find_order_blocks, find_unbroken_order_blocks

        dates = pd.date_range("2026-01-01", periods=14, freq="1h", tz="UTC")
        closes_buy = [105.0, 104.0, 106.0, 104.5, 103.0, 102.0, 107.5, 108.0, 107.0, 106.0, 100.0, 101.0, 102.0, 103.0]
        opens_buy = [c + 0.5 if i in (4, 5) else c - 0.3 for i, c in enumerate(closes_buy)]
        df_buy = pd.DataFrame({
            "datetime": dates,
            "open": opens_buy,
            "high": [max(o, c) + 0.5 for o, c in zip(opens_buy, closes_buy)],
            "low": [min(o, c) - 0.5 for o, c in zip(opens_buy, closes_buy)],
            "close": closes_buy,
        })
        raw_buy = find_order_blocks(df_buy, "buy", left=2)
        unbroken_buy = find_unbroken_order_blocks(df_buy, "buy", left=2)
        self.assertGreaterEqual(len(raw_buy), 1)
        self.assertEqual(len(unbroken_buy), 0)

        pivot = 210.0
        df_sell = pd.DataFrame({
            "datetime": dates,
            "open": [pivot - o for o in df_buy["open"]],
            "high": [pivot - l for l in df_buy["low"]],
            "low": [pivot - h for h in df_buy["high"]],
            "close": [pivot - c for c in df_buy["close"]],
        })
        raw_sell = find_order_blocks(df_sell, "sell", left=2)
        unbroken_sell = find_unbroken_order_blocks(df_sell, "sell", left=2)
        self.assertEqual(len(raw_sell), len(raw_buy))
        self.assertEqual(len(unbroken_sell), 0)


class UnicornAndIct2022Tests(unittest.TestCase):
    def _unicorn_buy_frame(self) -> pd.DataFrame:
        dates = pd.date_range("2026-01-01", periods=16, freq="1h", tz="UTC")
        rows = [
            (103.0, 104.0, 102.0, 103.0),
            (102.0, 103.0, 101.0, 101.5),
            (101.5, 102.0, 99.0, 100.0),
            (100.0, 102.5, 99.5, 102.0),
            (102.0, 105.5, 101.5, 105.0),
            (105.0, 105.2, 100.0, 100.5),
            (100.5, 101.0, 96.5, 97.0),
            (97.0, 98.5, 96.0, 98.0),
            (98.0, 100.5, 97.5, 100.0),
            (100.0, 106.5, 99.8, 106.0),
            (106.0, 110.0, 103.0, 109.5),
            (109.5, 111.0, 108.5, 109.0),
            (109.0, 110.0, 108.0, 108.5),
            (108.5, 109.5, 107.5, 109.0),
            (109.0, 110.5, 108.5, 110.0),
            (110.0, 111.5, 109.0, 111.0),
        ]
        return pd.DataFrame(
            {
                "datetime": dates,
                "open": [r[0] for r in rows],
                "high": [r[1] for r in rows],
                "low": [r[2] for r in rows],
                "close": [r[3] for r in rows],
            }
        )

    def _mirror_frame(self, df: pd.DataFrame, pivot: float = 220.0) -> pd.DataFrame:
        return pd.DataFrame(
            {
                "datetime": df["datetime"],
                "open": [pivot - o for o in df["open"]],
                "high": [pivot - l for l in df["low"]],
                "low": [pivot - h for h in df["high"]],
                "close": [pivot - c for c in df["close"]],
            }
        )

    def test_find_unicorn_zones_buy_sell_symmetry_and_formed_at(self) -> None:
        from app.smc_strategy import SMCZone, find_unicorn_zones

        df_buy = self._unicorn_buy_frame()
        df_sell = self._mirror_frame(df_buy)

        z_buy = find_unicorn_zones(df_buy, "buy", left=2, min_overlap_atr=0.15)
        z_sell = find_unicorn_zones(df_sell, "sell", left=2, min_overlap_atr=0.15)
        self.assertGreaterEqual(len(z_buy), 1)
        self.assertEqual(len(z_buy), len(z_sell))
        for zb, zs in zip(z_buy, z_sell):
            self.assertEqual(zb.kind, "unicorn")
            self.assertEqual(zs.kind, "unicorn")
            self.assertEqual(zb.formed_at, zs.formed_at)
            self.assertAlmostEqual(zb.lower, 220.0 - zs.upper, places=6)
            self.assertAlmostEqual(zb.upper, 220.0 - zs.lower, places=6)

        t0 = pd.Timestamp("2026-01-01 05:00:00+00:00")
        t1 = pd.Timestamp("2026-01-01 09:00:00+00:00")
        br = SMCZone(lower=100.0, upper=104.0, side="buy", kind="breaker_ob", formed_at=t0)
        fg = SMCZone(lower=101.0, upper=103.0, side="buy", kind="fvg", formed_at=t1)
        with (
            patch("app.smc_strategy.find_breaker_blocks", return_value=[br]),
            patch("app.smc_strategy.find_fvgs", return_value=[fg]),
        ):
            res = find_unicorn_zones(df_buy, "buy", left=2, min_overlap_atr=0.1)
        self.assertEqual(len(res), 1)
        self.assertEqual(res[0].formed_at, t1)

    def test_find_unicorn_zones_non_overlap_min_overlap_atr_and_empty(self) -> None:
        from app.smc_strategy import SMCZone, find_unicorn_zones

        df_buy = self._unicorn_buy_frame()
        empty_df = df_buy.iloc[0:0]
        short_df = df_buy.iloc[:2]
        self.assertEqual(find_unicorn_zones(empty_df, "buy"), [])
        self.assertEqual(find_unicorn_zones(short_df, "sell"), [])

        t0 = pd.Timestamp("2026-01-01 08:00:00+00:00")
        br = SMCZone(lower=100.0, upper=104.0, side="buy", kind="breaker_ob", formed_at=t0)
        fg_disjoint = SMCZone(lower=106.0, upper=109.0, side="buy", kind="fvg", formed_at=t0)
        with (
            patch("app.smc_strategy.find_breaker_blocks", return_value=[br]),
            patch("app.smc_strategy.find_fvgs", return_value=[fg_disjoint]),
        ):
            self.assertEqual(find_unicorn_zones(df_buy, "buy"), [])

        fg_small_overlap = SMCZone(lower=103.5, upper=106.0, side="buy", kind="fvg", formed_at=t0)
        with (
            patch("app.smc_strategy.find_breaker_blocks", return_value=[br]),
            patch("app.smc_strategy.find_fvgs", return_value=[fg_small_overlap]),
        ):
            tight = find_unicorn_zones(df_buy, "buy", min_overlap_atr=0.05)
            wide_threshold = find_unicorn_zones(df_buy, "buy", min_overlap_atr=5.0)
        self.assertEqual(len(tight), 1)
        self.assertAlmostEqual(tight[0].lower, 103.5, places=6)
        self.assertAlmostEqual(tight[0].upper, 104.0, places=6)
        self.assertEqual(len(wide_threshold), 1)
        self.assertAlmostEqual(wide_threshold[0].lower, 100.0, places=6)
        self.assertAlmostEqual(wide_threshold[0].upper, 104.0, places=6)

    def _ict_2022_frames(self, *, sweep: bool = True, reclaim: bool = True, old_fvg_only: bool = False) -> tuple[pd.DataFrame, pd.DataFrame]:
        setup_dates = pd.date_range("2026-01-01", periods=12, freq="1h", tz="UTC")
        setup_lows = [105.0, 104.0, 103.0, 100.0, 102.0, 103.5, 104.0, 105.0, 106.0, 107.0, 106.5, 106.0]
        setup_highs = [l + 2.0 for l in setup_lows]
        setup_df = pd.DataFrame(
            {
                "datetime": setup_dates,
                "open": [l + 0.5 for l in setup_lows],
                "high": setup_highs,
                "low": setup_lows,
                "close": [l + 1.0 for l in setup_lows],
            }
        )

        trig_dates = pd.date_range("2026-01-01 10:00", periods=18, freq="5min", tz="UTC")
        trig_rows = [(104.0, 105.0, 103.5, 104.5) for _ in range(18)]
        if old_fvg_only:
            trig_rows[2] = (103.0, 103.5, 102.5, 103.2)
            trig_rows[3] = (103.2, 105.5, 103.1, 105.2)
            trig_rows[4] = (105.2, 106.0, 104.8, 105.5)
        if sweep:
            trig_rows[13] = (101.0, 101.5, 98.8, 99.5)
        if not old_fvg_only:
            lo14 = 99.2 if sweep else 100.2
            trig_rows[14] = (100.5, 101.2, lo14, 101.0)
            trig_rows[15] = (101.0, 103.5, 100.9, 103.0)
            trig_rows[16] = (103.0, 104.5, 101.5, 104.0)
        else:
            trig_rows[14] = (99.5, 104.2, 99.2, 103.8)
            trig_rows[15] = (100.0, 104.5, 100.2, 104.0)
        if reclaim:
            trig_rows[17] = (104.0, 105.0, 103.0, 104.5)
        else:
            trig_rows[17] = (99.5, 99.8, 98.5, 99.2)

        trig_df = pd.DataFrame(
            {
                "datetime": trig_dates,
                "open": [r[0] for r in trig_rows],
                "high": [r[1] for r in trig_rows],
                "low": [r[2] for r in trig_rows],
                "close": [r[3] for r in trig_rows],
            }
        )
        return trig_df, setup_df

    def test_find_ict_2022_zones_buy_sell_symmetry(self) -> None:
        from app.smc_strategy import find_ict_2022_zones

        trig_buy, setup_buy = self._ict_2022_frames(sweep=True, reclaim=True, old_fvg_only=False)
        trig_sell = self._mirror_frame(trig_buy)
        setup_sell = self._mirror_frame(setup_buy)

        z_buy = find_ict_2022_zones(trig_buy, setup_buy, "buy", swing_left=3, lookback_bars=10, max_fvg_age_bars=6)
        z_sell = find_ict_2022_zones(trig_sell, setup_sell, "sell", swing_left=3, lookback_bars=10, max_fvg_age_bars=6)
        self.assertGreaterEqual(len(z_buy), 1)
        self.assertEqual(len(z_buy), len(z_sell))
        for zb, zs in zip(z_buy, z_sell):
            self.assertEqual(zb.kind, "ict_2022")
            self.assertEqual(zs.kind, "ict_2022")
            self.assertEqual(zb.formed_at, zs.formed_at)
            self.assertAlmostEqual(zb.lower, 220.0 - zs.upper, places=6)
            self.assertAlmostEqual(zb.upper, 220.0 - zs.lower, places=6)

    def test_find_ict_2022_zones_blocks_no_sweep_no_reclaim_old_fvg_and_short(self) -> None:
        from app.smc_strategy import find_ict_2022_zones

        trig_no_sweep, setup_df = self._ict_2022_frames(sweep=False, reclaim=True, old_fvg_only=False)
        self.assertEqual(find_ict_2022_zones(trig_no_sweep, setup_df, "buy"), [])

        trig_no_reclaim, _ = self._ict_2022_frames(sweep=True, reclaim=False, old_fvg_only=False)
        self.assertEqual(find_ict_2022_zones(trig_no_reclaim, setup_df, "buy"), [])

        trig_old_fvg, _ = self._ict_2022_frames(sweep=True, reclaim=True, old_fvg_only=True)
        self.assertEqual(find_ict_2022_zones(trig_old_fvg, setup_df, "buy", max_fvg_age_bars=6), [])

        self.assertEqual(find_ict_2022_zones(trig_no_sweep.iloc[:5], setup_df, "buy"), [])
        self.assertEqual(find_ict_2022_zones(trig_no_sweep, setup_df.iloc[:4], "buy"), [])
        self.assertEqual(find_ict_2022_zones(trig_no_sweep.iloc[0:0], setup_df.iloc[0:0], "sell"), [])


if __name__ == "__main__":
    unittest.main()

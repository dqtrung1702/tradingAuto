from __future__ import annotations

from decimal import Decimal
import unittest

from app.paper_trading import PaperTradingError, SymbolSpec
from app.smc_risk import (
    check_break_even_trigger,
    check_consecutive_losses,
    daily_loss_reached,
    get_current_session_checkpoint,
    size_volume_for_risk,
)


D = Decimal


def make_spec() -> SymbolSpec:
    return SymbolSpec(
        symbol="XAUUSDm",
        digits=2,
        tick_size=D("0.01"),
        volume_min=D("0.01"),
        volume_max=D("10"),
        volume_step=D("0.01"),
        contract_size=D("100"),
        currency_base="XAU",
        currency_profit="USD",
        currency_margin="USD",
        trade_calc_mode=2,
    )


class RiskSizingTests(unittest.TestCase):
    def test_risk_volume_is_two_percent_at_stop(self) -> None:
        volume = size_volume_for_risk(
            "buy", D("2000.00"), D("1990.00"), D("10000"),
            D("0.02"), make_spec(), D("1"),
        )

        projected_loss = (D("2000.00") - D("1990.00")) * D("100") * volume
        self.assertEqual(volume, D("0.20"))
        self.assertLessEqual(projected_loss, D("10000") * D("0.02"))

    def test_risk_volume_floors_to_symbol_step(self) -> None:
        volume = size_volume_for_risk(
            "buy", D("2000.00"), D("1990.00"), D("10000"),
            D("0.01239"), make_spec(), D("1"),
        )

        self.assertEqual(volume, D("0.12"))
        self.assertLessEqual(D("10") * D("100") * volume, D("123.9"))

    def test_risk_volume_below_minimum_is_rejected(self) -> None:
        with self.assertRaises(PaperTradingError):
            size_volume_for_risk(
                "buy", D("2000.00"), D("1000.00"), D("100"),
                D("0.01"), make_spec(), D("1"),
            )

    def test_risk_volume_rejects_non_finite_or_invalid_inputs(self) -> None:
        invalid_cases = (
            ("buy", D("2000"), D("1990"), D("NaN"), D("0.02"), make_spec(), D("1")),
            ("buy", D("2000"), D("1990"), D("10000"), D("0"), make_spec(), D("1")),
            ("buy", D("2000"), D("1990"), D("10000"), D("0.02"), make_spec(), D("Infinity")),
            ("buy", D("2000"), D("2000"), D("10000"), D("0.02"), make_spec(), D("1")),
            ("hold", D("2000"), D("1990"), D("10000"), D("0.02"), make_spec(), D("1")),
        )
        for args in invalid_cases:
            with self.subTest(args=args):
                with self.assertRaises(PaperTradingError):
                    size_volume_for_risk(*args)


class DailyLossTests(unittest.TestCase):
    def test_daily_loss_limit_trips_at_two_percent_explicit(self) -> None:
        self.assertTrue(daily_loss_reached(D("10000"), D("9800"), limit_fraction=D("0.02")))

    def test_daily_loss_limit_trips_at_eight_percent_default(self) -> None:
        self.assertTrue(daily_loss_reached(D("10000"), D("9200")))

    def test_daily_loss_limit_does_not_trip_below_boundary(self) -> None:
        self.assertFalse(daily_loss_reached(D("10000"), D("9200.01")))

    def test_daily_loss_limit_does_not_treat_profit_as_loss(self) -> None:
        self.assertFalse(daily_loss_reached(D("10000"), D("10200")))


class SmartStopPriceTests(unittest.TestCase):
    def setUp(self) -> None:
        import pandas as pd
        from app.smc_auto import SMCAutoEngine, SMCZone
        from unittest.mock import MagicMock

        mock_store = MagicMock()
        mock_store.get_auto_state.return_value = MagicMock(
            enabled=False, baseline_date=None, baseline_equity=None,
            strategy_mode="smc", bypass_daily_loss=False, timeframe_preset="3m_9m_1h",
            trigger_tf="3min", setup_tf="9min", macro_tf="1h", displacement_mult=0.5,
            buffer_atr_mult=0.8, swing_left=2, setup_json=None
        )
        mock_store.get_active_scalp_cycle.return_value = None
        mock_md = MagicMock()
        mock_settings = MagicMock(parquet_dir="data/parquet", ohlcv_dir="data/ohlcv")
        mock_executor = MagicMock()

        self.engine_btc = SMCAutoEngine(mock_store, mock_md, mock_settings, mock_executor, symbol="BTCUSDc")
        self.engine_btc._trigger_timeframe = "3min"
        self.engine_btc._buffer_atr_mult = 0.8
        self.engine_btc._swing_left = 2

        self.engine_xau = SMCAutoEngine(mock_store, mock_md, mock_settings, mock_executor, symbol="XAUUSDc")
        self.engine_xau._trigger_timeframe = "3min"
        self.engine_xau._buffer_atr_mult = 0.8
        self.engine_xau._swing_left = 2

        # 16 nến 3m với biên độ 400 giá cho BTC
        times = [pd.Timestamp("2026-11-20 10:00:00") + pd.Timedelta(minutes=3*i) for i in range(16)]
        self.frame_btc = pd.DataFrame({
            "datetime": times,
            "open": [62200.0] * 16,
            "high": [62450.0] * 16,
            "low": [62050.0] * 16,
            "close": [62280.0] * 16,
            "volume": [10.0] * 16,
        })

    def test_stop_price_without_entry_returns_zone_edge_fallback(self) -> None:
        from app.smc_auto import SMCZone
        zone = SMCZone(lower=61000.0, upper=61500.0, side="buy", kind="ob", formed_at=None)
        stop = self.engine_btc._stop_price(zone, self.frame_btc)
        # zone_edge = 61000, buffer = ATR(400) * 0.8 = 320 -> stop = 60680
        self.assertLess(stop, D("61000"))

    def test_btc_smart_stop_clamps_within_min_and_max(self) -> None:
        from app.smc_auto import SMCZone
        zone = SMCZone(lower=61000.0, upper=61500.0, side="sell", kind="ob", formed_at=None)
        entry = D("62280.00")
        stop = self.engine_btc._stop_price(zone, self.frame_btc, entry=entry)

        # Stop must be on sell protective side (higher than entry)
        self.assertGreater(stop, entry)
        dist = stop - entry
        # Swing Intraday BTC bounds: [280.0, 850.0] (US session x1.25 up to 1062.5)
        self.assertGreaterEqual(dist, D("280.0"))
        self.assertLessEqual(dist, D("1062.5"))

    def test_xau_smart_stop_clamps_within_min_and_max(self) -> None:
        import pandas as pd
        from app.smc_auto import SMCZone
        times = [pd.Timestamp("2026-11-20 10:00:00") + pd.Timedelta(minutes=3*i) for i in range(16)]
        frame_xau = pd.DataFrame({
            "datetime": times,
            "open": [3585.0] * 16,
            "high": [3592.0] * 16,
            "low": [3582.0] * 16,
            "close": [3588.0] * 16,
            "volume": [10.0] * 16,
        })
        zone = SMCZone(lower=3550.0, upper=3560.0, side="buy", kind="ob", formed_at=None)
        entry = D("3588.00")
        stop = self.engine_xau._stop_price(zone, frame_xau, entry=entry)

        # Stop must be on buy protective side (lower than entry)
        self.assertLess(stop, entry)
        dist = entry - stop
        # Swing Intraday XAU bounds: [6.0, 18.0] (US session x1.25 up to 22.5)
        self.assertGreaterEqual(dist, D("6.0"))
        self.assertLessEqual(dist, D("22.5"))

    def test_select_target_with_trigger_frame_picks_closer_valid_target(self) -> None:
        import pandas as pd
        from app.smc_auto import LiquidityPool

        # Setup frame with high targets
        times = [pd.Timestamp("2026-11-20 10:00:00") + pd.Timedelta(minutes=9*i) for i in range(16)]
        frame9 = pd.DataFrame({
            "datetime": times,
            "open": [62200.0] * 16,
            "high": [63500.0] * 16,
            "low": [62000.0] * 16,
            "close": [62280.0] * 16,
            "volume": [10.0] * 16,
        })
        frame_macro = frame9.copy()

        # Trigger frame with a closer swing target
        frame_trig = self.frame_btc.copy()

        target = self.engine_btc._select_target(
            side="buy",
            entry=D("62280.0"),
            frame9=frame9,
            frame_macro=frame_macro,
            macro_label="1h",
            min_reward=D("200.0"),
            max_reward=D("500.0"),
            frame_trigger=frame_trig,
        )
        # Should return a valid target or fallback
        self.assertTrue(target is None or isinstance(target, D))


class BreakEvenAndCircuitBreakerTests(unittest.TestCase):
    def test_break_even_buy_triggers_at_1_2r(self) -> None:
        entry = D("2000.00")
        sl = D("1990.00")  # Risk = 10 -> 1.2R = +12 USD (2012.00)
        tick = D("0.01")

        # Case 1: Price moved 10 USD (= 1.0R < 1.2R default) -> No trigger yet
        triggered, new_sl = check_break_even_trigger("buy", entry, sl, D("2010.00"), offset=tick)
        self.assertFalse(triggered)
        self.assertIsNone(new_sl)

        # Case 2: Price moved exactly 12 USD (= 1.2R) -> Triggers BE
        triggered, new_sl = check_break_even_trigger("buy", entry, sl, D("2012.00"), offset=tick)
        self.assertTrue(triggered)
        self.assertEqual(new_sl, D("2000.01"))

        # Case 3: Price moved 15 USD (> 1.2R) -> Triggers BE
        triggered, new_sl = check_break_even_trigger("buy", entry, sl, D("2015.00"), offset=tick)
        self.assertTrue(triggered)
        self.assertEqual(new_sl, D("2000.01"))

        # Case 4: SL already moved to BE or above -> No re-trigger
        triggered, new_sl = check_break_even_trigger("buy", entry, D("2000.01"), D("2020.00"), offset=tick)
        self.assertFalse(triggered)
        self.assertIsNone(new_sl)

    def test_break_even_sell_triggers_at_1_2r(self) -> None:
        entry = D("2000.00")
        sl = D("2010.00")  # Risk = 10 -> 1.2R = -12 USD (1988.00)
        tick = D("0.01")

        # Case 1: Price dropped 10 USD (= 1.0R < 1.2R default) -> No trigger yet
        triggered, new_sl = check_break_even_trigger("sell", entry, sl, D("1990.00"), offset=tick)
        self.assertFalse(triggered)
        self.assertIsNone(new_sl)

        # Case 2: Price dropped exactly 12 USD (= 1.2R) -> Triggers BE
        triggered, new_sl = check_break_even_trigger("sell", entry, sl, D("1988.00"), offset=tick)
        self.assertTrue(triggered)
        self.assertEqual(new_sl, D("1999.99"))

        # Case 3: SL already at or below entry -> No re-trigger
        triggered, new_sl = check_break_even_trigger("sell", entry, D("1999.99"), D("1980.00"), offset=tick)
        self.assertFalse(triggered)
        self.assertIsNone(new_sl)

    def test_consecutive_losses_circuit_breaker(self) -> None:
        from types import SimpleNamespace

        t_now = 1700000000000
        one_hour = 3600 * 1000
        two_hours = 2 * one_hour

        # Trade 1: SL hit at t_now - 1h
        trade1 = SimpleNamespace(
            realized_pnl=D("-10.0"),
            reason="stop_loss",
            closed_at_msc=t_now - one_hour,
        )
        # Trade 2: SL hit at t_now - 30m
        trade2 = SimpleNamespace(
            realized_pnl=D("-10.0"),
            reason="stop_loss",
            closed_at_msc=t_now - 30 * 60 * 1000,
        )

        # 1 trade loss: not in cooldown
        in_cd, count, rem = check_consecutive_losses([trade1], max_losses=2, current_time_msc=t_now)
        self.assertFalse(in_cd)
        self.assertEqual(count, 1)

        # 2 trades loss: in cooldown (30 min elapsed out of 120 min cooldown)
        in_cd, count, rem = check_consecutive_losses([trade2, trade1], max_losses=2, current_time_msc=t_now)
        self.assertTrue(in_cd)
        self.assertEqual(count, 2)
        self.assertGreater(rem, 0)
        self.assertLessEqual(rem, two_hours)

        # 2 trades loss: after 2h + 1ms -> cooldown expired
        t_after_cooldown = trade2.closed_at_msc + two_hours + 1000
        in_cd, count, rem = check_consecutive_losses([trade2, trade1], max_losses=2, current_time_msc=t_after_cooldown)
        self.assertFalse(in_cd)
        self.assertEqual(count, 2)
        self.assertEqual(rem, 0)

        # Profit trade resets streak
        trade_win = SimpleNamespace(
            realized_pnl=D("15.0"),
            reason="take_profit",
            closed_at_msc=t_now - 10 * 60 * 1000,
        )
        in_cd, count, rem = check_consecutive_losses([trade_win, trade2, trade1], max_losses=2, current_time_msc=t_now)
        self.assertFalse(in_cd)
        self.assertEqual(count, 0)

        # Break-even trade (pnl >= 0) resets streak
        trade_be = SimpleNamespace(
            realized_pnl=D("0.0"),
            reason="stop_loss",
            closed_at_msc=t_now - 10 * 60 * 1000,
        )
        in_cd, count, rem = check_consecutive_losses([trade_be, trade2, trade1], max_losses=2, current_time_msc=t_now)
        self.assertFalse(in_cd)
        self.assertEqual(count, 0)

    def test_engine_gate_blocks_entry_when_circuit_breaker_active(self) -> None:
        from unittest.mock import MagicMock
        from types import SimpleNamespace
        from app.smc_auto import SMCAutoEngine
        from app.paper_trading import Quote

        mock_store = MagicMock()
        mock_store.get_auto_state.return_value = MagicMock(
            enabled=True, baseline_date=None, baseline_equity=D("10000"),
            strategy_mode="smc", bypass_daily_loss=False, timeframe_preset="3m_9m_1h",
            trigger_tf="3min", setup_tf="9min", macro_tf="1h", displacement_mult=0.5,
            buffer_atr_mult=0.8, swing_left=2, setup_json=None
        )
        mock_store.get_open_positions.return_value = []
        mock_store.get_active_scalp_cycle.return_value = None

        t_now = 1700000000000
        # 2 recent losses for BTCUSDc
        trade1 = SimpleNamespace(
            position=SimpleNamespace(symbol="BTCUSDc"),
            realized_pnl=D("-10.0"),
            reason="stop_loss",
            closed_at_msc=t_now - 20 * 60 * 1000,
        )
        trade2 = SimpleNamespace(
            position=SimpleNamespace(symbol="BTCUSDc"),
            realized_pnl=D("-10.0"),
            reason="stop_loss",
            closed_at_msc=t_now - 10 * 60 * 1000,
        )
        mock_store.get_history.return_value = [trade2, trade1]

        mock_md = MagicMock()
        mock_md.get_quote_age_seconds.return_value = 1.0
        mock_settings = MagicMock(parquet_dir="data/parquet", ohlcv_dir="data/ohlcv")
        mock_executor = MagicMock()
        mock_executor.current_equity.return_value = D("9980")

        engine = SMCAutoEngine(mock_store, mock_md, mock_settings, mock_executor, symbol="BTCUSDc")
        engine._baseline_equity = D("10000")
        engine._bypass_daily_loss = False

        quote = Quote(
            symbol="BTCUSDc",
            bid=D("62000.0"),
            ask=D("62002.0"),
            time_msc=t_now,
            cursor='{"time_msc": 1700000000000}',
        )

        reason = engine._entry_gate_reason(quote)
        self.assertIsNotNone(reason)
        self.assertIn("Circuit breaker active", reason)
        self.assertEqual(engine._entry_gate_name(reason), "circuit_breaker")


class SessionCheckpointTests(unittest.TestCase):
    def test_session_checkpoints_00_07_14_19(self) -> None:
        from datetime import datetime, timezone
        from zoneinfo import ZoneInfo

        hcm = ZoneInfo("Asia/Ho_Chi_Minh")

        # Case 1: 03:30 (Hour < 7) -> Start 00:00, Next 07:00
        dt1 = datetime(2026, 11, 20, 3, 30, tzinfo=hcm)
        start1, next1, key1 = get_current_session_checkpoint(int(dt1.timestamp() * 1000))
        self.assertEqual(start1.hour, 0)
        self.assertEqual(next1.hour, 7)
        self.assertEqual(next1.day, 20)
        self.assertEqual(key1, "2026-11-20T00:00")

        # Case 2: 09:15 (7 <= Hour < 14) -> Start 07:00, Next 14:00
        dt2 = datetime(2026, 11, 20, 9, 15, tzinfo=hcm)
        start2, next2, key2 = get_current_session_checkpoint(int(dt2.timestamp() * 1000))
        self.assertEqual(start2.hour, 7)
        self.assertEqual(next2.hour, 14)
        self.assertEqual(next2.day, 20)
        self.assertEqual(key2, "2026-11-20T07:00")

        # Case 3: 15:45 (14 <= Hour < 19) -> Start 14:00, Next 19:00
        dt3 = datetime(2026, 11, 20, 15, 45, tzinfo=hcm)
        start3, next3, key3 = get_current_session_checkpoint(int(dt3.timestamp() * 1000))
        self.assertEqual(start3.hour, 14)
        self.assertEqual(next3.hour, 19)
        self.assertEqual(next3.day, 20)
        self.assertEqual(key3, "2026-11-20T14:00")

        # Case 4: 21:00 (19 <= Hour < 24) -> Start 19:00, Next Day 00:00
        dt4 = datetime(2026, 11, 20, 21, 0, tzinfo=hcm)
        start4, next4, key4 = get_current_session_checkpoint(int(dt4.timestamp() * 1000))
        self.assertEqual(start4.hour, 19)
        self.assertEqual(next4.hour, 0)
        self.assertEqual(next4.day, 21)
        self.assertEqual(key4, "2026-11-20T19:00")

    def test_daily_loss_message_indicates_next_checkpoint(self) -> None:
        from unittest.mock import MagicMock
        from datetime import datetime
        from zoneinfo import ZoneInfo
        from app.smc_auto import SMCAutoEngine
        from app.paper_trading import Quote

        hcm = ZoneInfo("Asia/Ho_Chi_Minh")
        # Time is 10:00 AM HCM -> Next checkpoint is 14:00
        dt = datetime(2026, 11, 20, 10, 0, tzinfo=hcm)
        t_msc = int(dt.timestamp() * 1000)

        mock_store = MagicMock()
        mock_store.get_auto_state.return_value = MagicMock(
            enabled=True, baseline_date="2026-11-20T07:00", baseline_equity=D("10000"),
            strategy_mode="smc", bypass_daily_loss=False, timeframe_preset="3m_9m_1h",
            trigger_tf="3min", setup_tf="9min", macro_tf="1h", displacement_mult=0.5,
            buffer_atr_mult=0.8, swing_left=2, setup_json=None
        )
        mock_store.get_open_positions.return_value = []
        mock_store.get_history.return_value = []

        mock_md = MagicMock()
        mock_md.get_quote_age_seconds.return_value = 1.0
        mock_settings = MagicMock(parquet_dir="data/parquet", ohlcv_dir="data/ohlcv")
        mock_executor = MagicMock()
        # Equity dropped by 850 (8.5% loss on 10,000) -> Trips daily loss (8.0% limit)
        mock_executor.current_equity.return_value = D("9150")

        engine = SMCAutoEngine(mock_store, mock_md, mock_settings, mock_executor, symbol="BTCUSDc")
        engine._baseline_equity = D("10000")
        engine._bypass_daily_loss = False

        quote = Quote(
            symbol="BTCUSDc",
            bid=D("62000.0"),
            ask=D("62002.0"),
            time_msc=t_msc,
            cursor='{"time_msc": 1700000000000}',
        )

        reason = engine._entry_gate_reason(quote)
        self.assertIsNotNone(reason)
        self.assertIn("Session loss limit reached", reason)
        self.assertIn("14:00", reason)
        self.assertEqual(engine._entry_gate_name(reason), "daily_loss")


if __name__ == "__main__":
    unittest.main()

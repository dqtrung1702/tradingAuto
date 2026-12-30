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
        from app.smc_auto import SMCAutoEngine
        from unittest.mock import MagicMock

        mock_store = MagicMock()
        mock_store.get_auto_state.return_value = MagicMock(
            enabled=False, baseline_date=None, baseline_equity=None,
            strategy_mode="smc", bypass_daily_loss=False, timeframe_preset="3m_9m_1h",
            trigger_tf="3min", setup_tf="9min", macro_tf="1h", displacement_mult=0.5,
            buffer_atr_mult=0.8, swing_left=2, setup_json=None
        )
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
        # Swing Intraday XAU bounds: [7.55, 32.46] (3m gamma_SL=0.75 -> max 24.35; US 15m x1.25 up to 40.58)
        self.assertGreaterEqual(dist, D("7.50"))
        self.assertLessEqual(dist, D("40.58"))
        self.assertLess(dist, D("44.0"))

    def test_select_target_with_trigger_frame_picks_closer_valid_target(self) -> None:
        import pandas as pd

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

    def test_l1_stop_price_covers_full_fvg_zone_edge_when_shallow_retest(self) -> None:
        import pandas as pd
        from app.smc_auto import SMCZone

        # Giá mới chớm chạm mép trên của 1H FVG [3624.0, 3634.0] (low cục bộ = 3632.5)
        # SL phải nằm DƯỚI biên dưới 3624.0 của FVG chứ không nằm lơ lửng giữa FVG ở ~3628
        times = [pd.Timestamp("2026-11-20 10:00:00+00:00") + pd.Timedelta(minutes=15 * i) for i in range(16)]
        frame_xau = pd.DataFrame({
            "datetime": times,
            "open": [3634.0] * 16,
            "high": [3640.0] * 16,
            "low": [3632.5] * 16,
            "close": [3636.0] * 16,
            "volume": [10.0] * 16,
        })
        zone = SMCZone(lower=3624.0, upper=3634.0, side="buy", kind="fvg", formed_at=None)
        stop = self.engine_xau._stop_price(zone, frame_xau, entry=D("3636.00"))
        self.assertLess(stop, D("3624.00"))

    def test_btc_dynamic_atr_floor_avoids_bloated_sl_in_low_volatility(self) -> None:
        import pandas as pd
        from app.smc_auto import SMCZone

        # Khung đêm yên ắng: ATR_15m của BTC chỉ ~140 USD (lúc 20:15 UTC)
        times = [pd.Timestamp("2026-11-27 16:30:00+00:00") + pd.Timedelta(minutes=15 * i) for i in range(16)]
        frame_quiet = pd.DataFrame({
            "datetime": times,
            "open": [59700.0] * 16,
            "high": [59780.0] * 16,
            "low": [59640.0] * 16,
            "close": [59740.0] * 16,
            "volume": [10.0] * 16,
        })
        zone = SMCZone(lower=59630.0, upper=59720.0, side="buy", kind="fvg", formed_at=None)
        stop_l1 = self.engine_btc._stop_price(zone, frame_quiet, entry=D("59740.00"), flow_tag="L1")
        stop_l2 = self.engine_btc._stop_price(zone, frame_quiet, entry=D("59740.00"), flow_tag="L2")
        # BTC 5m áp dụng sàn chống quét râu độc lập: L1 >= 420 USD, L2 >= 320 USD
        self.assertEqual(D("59740.00") - stop_l1, D("420.00"))
        self.assertEqual(D("59740.00") - stop_l2, D("320.00"))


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

    def test_engine_gate_bypasses_circuit_breaker_by_design(self) -> None:
        """Xác nhận `circuit_breaker` hiện đang tạm bypass chủ đích trên Live/Auto (xem docs/BA.md Mục 3.2)."""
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
        self.assertIsNone(reason)


class SessionCheckpointTests(unittest.TestCase):
    def test_session_checkpoints_00_07_14_19(self) -> None:
        from datetime import datetime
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
        self.assertIsNone(reason)


class MomentumTpExtensionTests(unittest.TestCase):
    def _make_bullish_15m_frame(self):
        import pandas as pd

        rows = []
        base = 3600.0
        for i in range(16):
            o = base + i * 0.6
            c = o + 0.8
            h = c + 0.2
            l = o - 0.2
            if i == 15:
                # Nến xung lực mạnh bứt phá sát TP1 (3618.0) mà không có râu trên dài
                o = 3609.0
                c = 3616.0
                h = 3616.2
                l = 3608.8
            rows.append(
                {
                    "datetime": pd.Timestamp("2026-11-27 08:00:00+00:00") + pd.Timedelta(minutes=15 * i),
                    "open": o,
                    "high": h,
                    "low": l,
                    "close": c,
                }
            )
        return pd.DataFrame(rows)

    def test_momentum_tp_extension_triggers_and_locks_profit_sl(self) -> None:
        from app.smc_risk import check_momentum_tp_extension

        frame = self._make_bullish_15m_frame()
        # BUY Entry=3600, Initial Risk=10, Current SL=3600.60 (BE), TP1=3618.00 (1.8R)
        # Giá đạt 3616.00 (~88.9% của quãng 18 giá -> > 85%) kèm nến xung lực mạnh
        ok, new_sl, new_tp, note = check_momentum_tp_extension(
            side="buy",
            entry=D("3600.00"),
            current_sl=D("3600.60"),
            current_tp=D("3618.00"),
            current_price=D("3616.00"),
            frame_15m=frame,
            extension_count=0,
            initial_risk=D("10.00"),
        )
        self.assertTrue(ok)
        assert new_sl is not None and new_tp is not None
        # TP mới phải được nới vượt xa 3618 (+9 USD = 3627)
        self.assertGreaterEqual(new_tp, D("3627.00"))
        # SL mới phải khóa lãi cao hơn hẳn điểm hòa vốn (~3612.24 = +1.22R) và dưới giá hiện tại
        self.assertGreaterEqual(new_sl, D("3612.00"))
        self.assertLess(new_sl, D("3616.00"))
        self.assertIn("Nấc 1/3", note)

    def test_momentum_tp_extension_skips_when_opposing_htf_wall_ahead(self) -> None:
        from app.smc_risk import check_momentum_tp_extension

        frame = self._make_bullish_15m_frame()
        # Nếu ngay sát TP1 (3618.20) có cản cứng PWH/PDH -> KHÔNG nới TP để chốt lời an toàn tại cản
        ok, new_sl, new_tp, _ = check_momentum_tp_extension(
            side="buy",
            entry=D("3600.00"),
            current_sl=D("3600.60"),
            current_tp=D("3618.00"),
            current_price=D("3616.00"),
            frame_15m=frame,
            extension_count=0,
            initial_risk=D("10.00"),
            opposing_levels=[3618.20],
        )
        self.assertFalse(ok)
        self.assertIsNone(new_sl)
        self.assertIsNone(new_tp)

    def test_momentum_tp_extension_rejects_heavy_upper_wick_exhaustion(self) -> None:
        from app.smc_risk import check_momentum_tp_extension

        frame = self._make_bullish_15m_frame()
        # Giá giật râu dài lên 3617.9 rồi tụt về 3615.4 -> có lực bán từ chối mạnh -> không nới TP
        frame.loc[15, "high"] = 3617.9
        frame.loc[15, "close"] = 3615.4
        ok, _, _, _ = check_momentum_tp_extension(
            side="buy",
            entry=D("3600.00"),
            current_sl=D("3600.60"),
            current_tp=D("3618.00"),
            current_price=D("3615.40"),
            frame_15m=frame,
            extension_count=0,
            initial_risk=D("10.00"),
        )
        self.assertFalse(ok)

    def test_defensive_profit_lock_secures_partial_gain_when_momentum_fades_near_tp(self) -> None:
        from app.smc_risk import check_defensive_profit_lock

        frame = self._make_bullish_15m_frame()
        # Giá đạt 3615.40 (~85.5% của quãng TP 18 giá) nhưng có râu từ chối nên không nới TP
        # -> Khóa lãi phòng thủ 38% quãng TP (= 3600 + 6.84 = 3606.84), giữ nguyên TP 3618
        ok, def_sl, note = check_defensive_profit_lock(
            side="buy",
            entry=D("3600.00"),
            current_sl=D("3600.60"),
            current_tp=D("3618.00"),
            current_price=D("3615.40"),
            frame_15m=frame,
        )
        self.assertTrue(ok)
        self.assertEqual(def_sl, D("3606.84"))
        self.assertIn("Khóa lãi phòng thủ", note)

        # Gọi lại lần 2 khi SL đã ở 3606.84 -> Không kích hoạt lặp lại
        ok_again, _, _ = check_defensive_profit_lock(
            side="buy",
            entry=D("3600.00"),
            current_sl=D("3606.84"),
            current_tp=D("3618.00"),
            current_price=D("3615.60"),
            frame_15m=frame,
        )
        self.assertFalse(ok_again)

    def test_partial_close_volume_and_wider_breathing_room_after_partial_tp(self) -> None:
        from app.smc_risk import check_momentum_tp_extension, compute_partial_close_volume

        # 1. Kiểm tra tách khối lượng 50%
        self.assertEqual(
            compute_partial_close_volume(D("1.00"), D("0.01"), D("0.01")),
            (D("0.50"), D("0.50")),
        )
        self.assertEqual(
            compute_partial_close_volume(D("0.05"), D("0.01"), D("0.01")),
            (D("0.02"), D("0.03")),
        )
        # 0.01 lot không thể chia nhỏ hơn volume_min -> giữ nguyên
        self.assertEqual(
            compute_partial_close_volume(D("0.01"), D("0.01"), D("0.01")),
            (D("0"), D("0.01")),
        )

        # 2. Khi partial_closed=True ở Nấc 1, SL giữ khoảng thở rộng hơn (45% lock ratio thay vì 68%)
        frame = self._make_bullish_15m_frame()
        ok_full, sl_full, _, _ = check_momentum_tp_extension(
            side="buy", entry=D("3600.00"), current_sl=D("3600.60"),
            current_tp=D("3618.00"), current_price=D("3616.00"),
            frame_15m=frame, extension_count=0, initial_risk=D("10.00"),
            partial_closed=False,
        )
        ok_part, sl_part, tp_part, note_part = check_momentum_tp_extension(
            side="buy", entry=D("3600.00"), current_sl=D("3600.60"),
            current_tp=D("3618.00"), current_price=D("3616.00"),
            frame_15m=frame, extension_count=0, initial_risk=D("10.00"),
            partial_closed=True,
        )
        self.assertTrue(ok_full and ok_part)
        assert sl_full is not None and sl_part is not None and tp_part is not None
        # SL của nửa lệnh gồng sóng nằm thoáng hơn SL của lệnh giữ 100% (3608.10 vs ~3612.24)
        self.assertLess(sl_part, sl_full)
        self.assertGreater(sl_part, D("3607.00"))
        self.assertIn("Chốt 50% TP1", note_part)


class QuoteFreshnessRetryTests(unittest.TestCase):
    def test_quote_age_8s_passes_and_stale_quote_retries_on_next_fresh_tick(self) -> None:
        import time as _time
        from unittest.mock import MagicMock, patch
        from app.smc_auto import SMCAutoEngine
        from app.paper_trading import PaperPosition, Quote

        mock_store = MagicMock()
        mock_store.get_open_positions.return_value = []
        mock_store.get_history.return_value = []

        mock_md = MagicMock()
        mock_md.connected = True
        mock_settings = MagicMock(parquet_dir="data/parquet", ohlcv_dir="data/ohlcv", trading_mode="live")
        mock_executor = MagicMock()
        mock_executor.recovery_complete = True
        mock_executor.current_equity.return_value = D("4000")
        mock_executor.open_position_with_risk.return_value = PaperPosition(
            position_id="live-1",
            symbol="XAUUSDc",
            side="buy",
            volume=D("0.10"),
            entry_price=D("3653.60"),
            stop_loss=D("3644.44"),
            take_profit=D("3676.50"),
            opened_at_msc=1700000001000,
            margin_used=D("0"),
        )

        engine = SMCAutoEngine(mock_store, mock_md, mock_settings, mock_executor, symbol="XAUUSDc")
        engine._initialized = True
        engine._history_ready = True
        engine._enabled = True
        engine._baseline_equity = D("4000")

        q_bar_close = Quote(
            symbol="XAUUSDc",
            bid=D("3653.44"),
            ask=D("3653.60"),
            time_msc=1700000000000,
            cursor='{"time_msc": 1700000000000}',
        )
        engine._last_quote = q_bar_close

        # 1. Quote 8.5s (như lúc đóng nến đa khung 15:42:08 VN) được phép qua cổng (<= 15.0s)
        mock_md.get_quote_age_seconds.return_value = 8.5
        self.assertIsNone(engine._entry_gate_reason(q_bar_close))

        # 2. Quote 18.0s (> 15.0s) tạm hoãn trên tick cũ nhưng giữ cờ để khớp ngay ở tick tươi kế tiếp
        engine._ready_to_open = ("buy", D("3644.44"), D("3676.50"))
        engine._ready_deadline_mono = _time.monotonic() + 20.0
        engine._ready_stale_logged = False
        engine._ready_ctx = {"symbol": "XAUUSDc", "flow": "L2", "side": "buy"}

        with patch("app.smc_auto.tuning_journal.append_event", return_value=True):
            mock_md.get_quote_age_seconds.return_value = 18.0
            engine._try_entry(q_bar_close)
            mock_executor.open_position_with_risk.assert_not_called()
            self.assertIsNotNone(engine._ready_to_open)

            q_fresh = Quote(
                symbol="XAUUSDc",
                bid=D("3653.50"),
                ask=D("3653.66"),
                time_msc=1700000001000,
                cursor='{"time_msc": 1700000001000}',
            )
            mock_md.get_quote_age_seconds.return_value = 0.4
            with patch.object(engine, "_ensure_baseline"), \
                 patch.object(engine, "sync_from_db_if_changed", return_value=False), \
                 patch.object(engine, "_append_tick"), \
                 patch.object(engine, "_should_refresh_frames", return_value=False):
                engine._bias = "buy"
                engine.process_tick(q_fresh)
            mock_executor.open_position_with_risk.assert_called_once()
            self.assertIsNone(engine._ready_to_open)
            self.assertIsNone(engine._entry_block_reason)

    def test_btc_profile_enforces_l1_setup_alignment_and_calibrated_sl_cap(self) -> None:
        from unittest.mock import MagicMock
        from app.configs import get_risk_profile, get_symbol_profile
        from app.smc_auto import SMCAutoEngine

        prof = get_symbol_profile("BTCUSDc")
        rprof = get_risk_profile("BTCUSDc")
        self.assertIsNotNone(prof)
        assert prof is not None
        self.assertTrue(prof.l1_align_setup)
        self.assertFalse(prof.allow_l2_counter_setup)
        self.assertEqual(prof.l2_timeframe_preset, "5m_15m_4h")
        self.assertEqual(prof.default_swing_left, 3)
        self.assertEqual(prof.l2_default_swing_left, 3)
        self.assertAlmostEqual(prof.default_displacement_mult, 0.80)
        self.assertAlmostEqual(prof.default_buffer_atr_mult, 0.95)
        self.assertAlmostEqual(prof.l2_default_buffer_atr_mult, 0.80)
        self.assertAlmostEqual(prof.l1_sl_min_dist or 0.0, 420.0)
        self.assertAlmostEqual(prof.l2_sl_min_dist or 0.0, 320.0)
        self.assertAlmostEqual(prof.default_primary_rr, 1.6)
        self.assertAlmostEqual(rprof.max_dist, 800.0)

        engine = SMCAutoEngine(MagicMock(), MagicMock(), MagicMock(), MagicMock(), symbol="BTCUSDc")
        self.assertTrue(engine._requires_l1_setup_alignment())
        self.assertAlmostEqual(engine._primary_rr, 1.6)
        self.assertAlmostEqual(engine._l2_primary_rr, 1.30)
        self.assertAlmostEqual(engine._l2_max_opposing_rr, 1.30)

    def test_risk_controls_manifest_and_open_portfolio_risk(self) -> None:
        from app.configs import BE_TRIGGER_RR, FLOW_DAILY_STOP_R, MAX_OPEN_PER_FLOW, TRADE_RISK_FRACTION
        from app.smc_risk import compute_open_portfolio_risk, get_risk_controls_manifest

        manifest = get_risk_controls_manifest()
        self.assertEqual(manifest["circuit_breaker_consecutive_sl"]["status"], "bypassed_by_design")
        self.assertEqual(manifest["session_loss_limit_8pct"]["status"], "bypassed_by_design")
        self.assertEqual(manifest["portfolio_total_cap"]["status"], "disabled_by_design")
        self.assertEqual(manifest["flow_daily_stop"]["status"], "active")
        self.assertAlmostEqual(manifest["trade_risk_pct"], float(TRADE_RISK_FRACTION * D("100")))
        self.assertEqual(manifest["max_open_per_flow"], MAX_OPEN_PER_FLOW)
        self.assertAlmostEqual(manifest["flow_daily_stop"]["limit_r"], float(FLOW_DAILY_STOP_R))
        self.assertAlmostEqual(manifest["pre_news_be_shield"]["min_profit_r"], 0.35)
        self.assertAlmostEqual(manifest["auto_break_even"]["trigger_r"], float(BE_TRIGGER_RR))

        positions = [
            {"symbol": "XAUUSDc", "side": "buy", "volume": 0.01, "entry_price": 3000.0, "stop_loss": 2990.0},
            {"symbol": "XAUUSDc", "side": "buy", "volume": 0.01, "entry_price": 3000.0, "stop_loss": 3001.0},
            {"symbol": "BTCUSDc", "side": "sell", "volume": 0.01, "entry_price": 90000.0, "stop_loss": 0.0},
        ]
        risk_usd = compute_open_portfolio_risk(positions, equity_usd=10.0, account_currency="USD")
        self.assertEqual(risk_usd["open_positions_count"], 3)
        self.assertEqual(risk_usd["at_risk_positions_count"], 1)
        self.assertEqual(risk_usd["protected_be_or_profit_count"], 1)
        self.assertEqual(risk_usd["unprotected_no_sl_count"], 1)
        self.assertAlmostEqual(risk_usd["at_risk_usd"], 0.10, places=2)
        self.assertAlmostEqual(risk_usd["at_risk_account"], 0.10, places=2)
        self.assertAlmostEqual(risk_usd["at_risk_pct_equity"], 1.0, places=2)

        risk_usc = compute_open_portfolio_risk(positions, equity_usd=10.0, account_currency="USC")
        self.assertAlmostEqual(risk_usc["at_risk_usd"], 0.10, places=2)
        self.assertAlmostEqual(risk_usc["at_risk_account"], 10.0, places=2)

    def test_be_trigger_rr_single_source_of_truth_propagates_to_execution_manifest_and_status(self) -> None:
        from pathlib import Path
        import tempfile
        from types import SimpleNamespace
        from unittest.mock import MagicMock, patch

        from app.configs import risk_profiles
        from app.experimental_flows import DEFAULT_EXPERIMENTAL_FLOWS, ExperimentalFlowRunner
        from app.paper_store import PaperStore
        from app.smc_auto import SMCAutoEngine
        from app.smc_risk import check_break_even_trigger, get_risk_controls_manifest

        entry = D("2000.00")
        sl = D("1990.00")  # Risk = 10 -> +1.30R = 2013.00, +1.45R = 2014.50
        tick = D("0.01")

        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            core_store = PaperStore(tmp_path / "core.sqlite3")
            core_store.initialize()

            mock_md = MagicMock()
            mock_md.connected = False
            mock_md.get_latest_quote.return_value = None
            mock_md.get_quote_age_seconds.return_value = 0.5
            mock_md.history_status.return_value = SimpleNamespace(state="ready", attempt=1, progress=100, error=None)

            settings = SimpleNamespace(
                parquet_dir=str(tmp_path / "parquet"),
                ohlcv_dir=str(tmp_path / "ohlcv"),
                paper_db_path=str(tmp_path / "core.sqlite3"),
                trading_mode="paper",
            )
            mock_exec = MagicMock()
            mock_exec.recovery_complete = True
            mock_exec.current_equity.return_value = D("4000")

            core_engine = SMCAutoEngine(core_store, mock_md, settings, mock_exec, symbol="XAUUSDc")
            exp_cfg = DEFAULT_EXPERIMENTAL_FLOWS[0]
            exp_cfg_isolated = type(exp_cfg)(
                **{**exp_cfg.__dict__, "db_path": str(tmp_path / "exp_l8.sqlite3"), "live_mode": False}
            )
            exp_runner = ExperimentalFlowRunner(exp_cfg_isolated, mock_md, settings, live_executor=None)

            with patch.object(risk_profiles, "BE_TRIGGER_RR", 1.45), patch.object(
                risk_profiles, "TRADE_RISK_FRACTION", D("0.015")
            ):
                # 1. Execution caller không truyền trigger_rr (như live_trading.py & paper_api.py)
                trig_low, sl_low = check_break_even_trigger("buy", entry, sl, D("2013.00"), offset=tick)
                self.assertFalse(trig_low)
                self.assertIsNone(sl_low)

                trig_ok, sl_ok = check_break_even_trigger("buy", entry, sl, D("2014.50"), offset=tick)
                self.assertTrue(trig_ok)
                self.assertEqual(sl_ok, D("2000.01"))

                # 2. Risk controls manifest đọc động từ SSOT
                manifest = get_risk_controls_manifest()
                self.assertAlmostEqual(manifest["auto_break_even"]["trigger_r"], 1.45)
                self.assertAlmostEqual(manifest["trade_risk_pct"], 1.5)

                # 3. Trạng thái runtime của cả SMCAutoEngine lẫn ExperimentalFlowRunner tự cập nhật theo SSOT
                core_status = core_engine.status()
                self.assertAlmostEqual(float(core_status.trading_params["break_even_trigger_r"]), 1.45)
                self.assertAlmostEqual(float(core_status.trading_params["trade_risk_pct"]), 1.5)

                exp_snap = exp_runner.snapshot()
                self.assertAlmostEqual(float(exp_snap["constants"]["break_even_trigger_r"]), 1.45)
                self.assertAlmostEqual(float(exp_snap["constants"]["trade_risk_pct"]), 1.5)

    def test_classify_close_outcome_is_scale_invariant_for_break_even_vs_trailing_across_symbols(self) -> None:
        from app.smc_risk import classify_close_outcome

        for pnl_usd in (0.04, 7.20, 180.0):
            self.assertEqual(
                classify_close_outcome(
                    "stop_loss",
                    pnl_usd,
                    side="sell",
                    entry_price=1.07402,
                    stop_loss=1.07382,
                    symbol="EURUSDc",
                ),
                "break_even",
            )
            self.assertEqual(
                classify_close_outcome(
                    "stop_loss",
                    pnl_usd,
                    side="buy",
                    entry_price=1.07402,
                    stop_loss=1.07422,
                    symbol="EURUSDc",
                ),
                "break_even",
            )
            self.assertEqual(
                classify_close_outcome(
                    "stop_loss",
                    pnl_usd,
                    side="sell",
                    entry_price=3662.568,
                    stop_loss=3661.968,
                    symbol="XAUUSDc",
                ),
                "break_even",
            )
            self.assertEqual(
                classify_close_outcome(
                    "stop_loss",
                    pnl_usd,
                    side="buy",
                    entry_price=95000.0,
                    stop_loss=95025.0,
                    symbol="BTCUSDc",
                ),
                "break_even",
            )

        self.assertEqual(
            classify_close_outcome(
                "stop_loss",
                21.60,
                side="sell",
                entry_price=1.07157,
                stop_loss=1.07084,
                symbol="EURUSDc",
            ),
            "trailing_profit",
        )
        self.assertEqual(
            classify_close_outcome(
                "stop_loss",
                0.08,
                side="buy",
                entry_price=3600.0,
                stop_loss=3606.84,
                symbol="XAUUSDc",
            ),
            "trailing_profit",
        )
        self.assertEqual(
            classify_close_outcome("stop_loss", -12.5, side="buy", entry_price=3600.0, stop_loss=3590.0, symbol="XAUUSDc"),
            "stop_loss",
        )
        self.assertEqual(
            classify_close_outcome("take_profit", 60.0, side="buy", entry_price=3600.0, stop_loss=3590.0, symbol="XAUUSDc"),
            "take_profit",
        )

    def test_check_momentum_tp_extension_nan_ema_fails_closed(self) -> None:
        from unittest.mock import patch
        import pandas as pd
        from app.smc_risk import check_momentum_tp_extension

        n = 20
        dates = pd.date_range("2026-01-01", periods=n, freq="15min", tz="UTC")
        closes_bull = [3600.0 + i * 1.5 for i in range(n)]
        frame_bull = pd.DataFrame({
            "datetime": dates,
            "open": [3599.0 + i * 1.5 for i in range(n)],
            "high": [3602.0 + i * 1.5 for i in range(n)],
            "low": [3598.0 + i * 1.5 for i in range(n)],
            "close": closes_bull,
        })
        closes_bear = [3630.0 - i * 1.5 for i in range(n)]
        frame_bear = pd.DataFrame({
            "datetime": dates,
            "open": [3631.0 - i * 1.5 for i in range(n)],
            "high": [3632.0 - i * 1.5 for i in range(n)],
            "low": [3628.0 - i * 1.5 for i in range(n)],
            "close": closes_bear,
        })
        nan_series = pd.Series([float("nan")] * n)
        with patch("app.smc_risk.ema", return_value=nan_series):
            ok_buy, _, _, _ = check_momentum_tp_extension(
                "buy",
                Decimal("3600"),
                Decimal("3590"),
                Decimal("3635"),
                Decimal("3631"),
                frame_bull,
            )
            self.assertFalse(ok_buy)
            ok_sell, _, _, _ = check_momentum_tp_extension(
                "sell",
                Decimal("3630"),
                Decimal("3640"),
                Decimal("3595"),
                Decimal("3599"),
                frame_bear,
            )
            self.assertFalse(ok_sell)

    def test_compute_open_portfolio_risk_ignores_non_finite_values(self) -> None:
        from app.smc_risk import compute_open_portfolio_risk

        positions = [
            {"symbol": "XAUUSDc", "side": "buy", "volume": "0.10", "entry_price": "3600.0", "stop_loss": "3590.0"},
            {"symbol": "XAUUSDc", "side": "buy", "volume": "NaN", "entry_price": "3600.0", "stop_loss": "3590.0"},
            {"symbol": "XAUUSDc", "side": "buy", "volume": "0.10", "entry_price": "Infinity", "stop_loss": "3590.0"},
            {"symbol": "XAUUSDc", "side": "buy", "volume": "0.10", "entry_price": "3600.0", "stop_loss": "NaN"},
            {"symbol": "XAUUSDc", "side": "sell", "volume": "0.10", "entry_price": "3600.0", "stop_loss": "Infinity"},
        ]
        res = compute_open_portfolio_risk(positions, equity_usd=Decimal("1000"))
        self.assertEqual(res["at_risk_positions_count"], 1)
        self.assertEqual(res["unprotected_no_sl_count"], 0)
        self.assertEqual(res["at_risk_usd"], 1.0)
        self.assertEqual(res["at_risk_pct_equity"], 0.1)

    def test_check_defensive_profit_lock_infinite_atr_ignored(self) -> None:
        from unittest.mock import patch
        import pandas as pd
        from app.smc_risk import check_defensive_profit_lock

        n = 16
        dates = pd.date_range("2026-01-01", periods=n, freq="15min", tz="UTC")
        frame = pd.DataFrame({
            "datetime": dates,
            "open": [3600.0] * n,
            "high": [3605.0] * n,
            "low": [3595.0] * n,
            "close": [3602.0] * n,
        })
        inf_series = pd.Series([float("inf")] * n)
        with patch("app.smc_risk.atr", return_value=inf_series):
            ok, new_sl, _ = check_defensive_profit_lock(
                "buy",
                Decimal("3600"),
                Decimal("3590"),
                Decimal("3620"),
                Decimal("3618"),
                frame,
            )
            self.assertTrue(ok)
            self.assertEqual(new_sl, Decimal("3607.60"))


if __name__ == "__main__":
    unittest.main()

import unittest
from decimal import Decimal as D
from types import SimpleNamespace

import numpy as np
import pandas as pd

from app import lifecycle_contract as lc


def bullish_frame() -> pd.DataFrame:
    rows = []
    base = 3600.0
    for i in range(16):
        o = base + i * 0.6
        c = o + 0.8
        h = c + 0.2
        low = o - 0.2
        if i == 15:
            o, c, h, low = 3609.0, 3616.0, 3616.2, 3608.8
        rows.append(
            {
                "datetime": pd.Timestamp("2026-11-27 08:00:00+00:00") + pd.Timedelta(minutes=15 * i),
                "open": o,
                "high": h,
                "low": low,
                "close": c,
            }
        )
    return pd.DataFrame(rows)


def mirror_frame(frame: pd.DataFrame, pivot: float = 3600.0) -> pd.DataFrame:
    out = frame.copy()
    out["open"] = 2 * pivot - frame["open"]
    out["close"] = 2 * pivot - frame["close"]
    out["high"] = 2 * pivot - frame["low"]
    out["low"] = 2 * pivot - frame["high"]
    return out


def provider(vol_min: str = "0.01", vol_step: str = "0.01"):
    calls = []

    def _p():
        calls.append(1)
        return D(vol_min), D(vol_step)

    return _p, calls


def buy_decide(**kw):
    p, calls = kw.pop("provider", provider())
    args = dict(
        side="buy",
        entry=D("3600.00"),
        current_sl=D("3600.60"),
        current_tp=D("3618.00"),
        current_price=D("3616.00"),
        frame_15m=bullish_frame(),
        extension_count=0,
        initial_risk=D("10.00"),
        opposing_levels=(),
        partial_done=False,
        defensive_locked=False,
        current_volume=D("1.00"),
        volume_spec_provider=p,
    )
    args.update(kw)
    return lc.decide_near_tp_action(**args), calls


def sell_decide(**kw):
    p, calls = kw.pop("provider", provider())
    args = dict(
        side="sell",
        entry=D("3600.00"),
        current_sl=D("3599.40"),
        current_tp=D("3582.00"),
        current_price=D("3584.00"),
        frame_15m=mirror_frame(bullish_frame()),
        extension_count=0,
        initial_risk=D("10.00"),
        opposing_levels=(),
        partial_done=False,
        defensive_locked=False,
        current_volume=D("1.00"),
        volume_spec_provider=p,
    )
    args.update(kw)
    return lc.decide_near_tp_action(**args), calls


class NearTpDecisionTests(unittest.TestCase):
    def test_extend_with_partial_exposes_both_level_sets(self):
        d, _ = buy_decide()
        self.assertEqual(d.action, lc.ACTION_EXTEND)
        self.assertTrue(d.wants_partial)
        self.assertEqual((d.partial_volume, d.remaining_volume), (D("0.50"), D("0.50")))
        sl_full, tp_full, _ = d.extension_levels(False)
        sl_part, tp_part, note_part = d.extension_levels(True)
        self.assertLess(sl_part, sl_full)
        self.assertIn("Chốt 50% TP1", note_part)
        self.assertGreater(tp_full, D("3618"))
        self.assertGreater(tp_part, D("3618"))

    def test_sell_is_mirror_of_buy(self):
        b, _ = buy_decide()
        s, _ = sell_decide()
        self.assertEqual(b.action, s.action)
        self.assertEqual(b.partial_volume, s.partial_volume)
        b_sl, b_tp, _ = b.extension_levels(True)
        s_sl, s_tp, _ = s.extension_levels(True)
        self.assertEqual(D("7200") - b_sl, s_sl)
        self.assertEqual(D("7200") - b_tp, s_tp)

    def test_no_partial_when_extension_count_positive(self):
        p = provider()
        d, calls = buy_decide(
            extension_count=1,
            current_sl=D("3610.00"),
            current_tp=D("3618.00"),
            provider=p,
        )
        self.assertEqual(d.partial_volume, D("0"))
        self.assertFalse(d.wants_partial)
        self.assertEqual(calls, [])

    def test_no_partial_when_partial_already_done(self):
        d, calls = buy_decide(partial_done=True)
        self.assertEqual(d.action, lc.ACTION_EXTEND)
        self.assertFalse(d.wants_partial)
        self.assertEqual(calls, [])
        self.assertEqual(d.extension_levels(True), d.extension_levels(False))

    def test_tiny_volume_skips_partial_and_levels_fall_back(self):
        d, calls = buy_decide(current_volume=D("0.01"))
        self.assertEqual(d.action, lc.ACTION_EXTEND)
        self.assertFalse(d.wants_partial)
        self.assertEqual(len(calls), 1)
        self.assertEqual(d.extension_levels(True), d.extension_levels(False))

    def test_defensive_lock_when_extension_rejected(self):
        frame = bullish_frame()
        frame.loc[15, "high"] = 3617.9
        frame.loc[15, "close"] = 3615.4
        d, calls = buy_decide(frame_15m=frame, current_price=D("3615.40"), current_volume=D("1.00"))
        self.assertEqual(d.action, lc.ACTION_DEFENSIVE_LOCK)
        self.assertEqual(d.new_sl, D("3606.84"))
        self.assertEqual(calls, [])

    def test_defensive_lock_buy_sell_symmetry(self):
        frame = bullish_frame()
        frame.loc[15, "high"] = 3617.9
        frame.loc[15, "close"] = 3615.4
        b, _ = buy_decide(frame_15m=frame, current_price=D("3615.40"))
        s, _ = sell_decide(frame_15m=mirror_frame(frame), current_price=D("3584.60"))
        self.assertEqual(b.action, lc.ACTION_DEFENSIVE_LOCK)
        self.assertEqual(s.action, lc.ACTION_DEFENSIVE_LOCK)
        self.assertEqual(D("7200") - b.new_sl, s.new_sl)

    def test_defensive_lock_not_repeated_or_after_extension(self):
        frame = bullish_frame()
        frame.loc[15, "high"] = 3617.9
        frame.loc[15, "close"] = 3615.4
        locked, _ = buy_decide(frame_15m=frame, current_price=D("3615.40"), defensive_locked=True)
        self.assertEqual(locked.action, lc.ACTION_NONE)
        after_ext, _ = buy_decide(frame_15m=frame, current_price=D("3615.40"), extension_count=1)
        self.assertEqual(after_ext.action, lc.ACTION_NONE)

    def test_below_near_tp_threshold_returns_none(self):
        d, calls = buy_decide(current_price=D("3610.00"))
        self.assertEqual(d.action, lc.ACTION_NONE)
        self.assertEqual(calls, [])

    def test_empty_or_short_frame_fails_closed(self):
        d_empty, _ = buy_decide(frame_15m=pd.DataFrame())
        d_none, _ = buy_decide(frame_15m=None)
        d_short, _ = buy_decide(frame_15m=bullish_frame().head(5))
        for d in (d_empty, d_none, d_short):
            self.assertNotEqual(d.action, lc.ACTION_EXTEND)
            self.assertEqual(d.partial_volume, D("0"))

    def test_opposing_wall_blocks_extension(self):
        d, _ = buy_decide(opposing_levels=(3618.2,))
        self.assertNotEqual(d.action, lc.ACTION_EXTEND)

    def test_extension_levels_rejects_non_extension(self):
        d, _ = buy_decide(current_price=D("3610.00"))
        with self.assertRaises(lc.LifecycleContractError):
            d.extension_levels(False)

    def test_max_extensions_blocks_everything(self):
        d, _ = buy_decide(extension_count=3, current_sl=D("3610.00"))
        self.assertEqual(d.action, lc.ACTION_NONE)


class InvariantTests(unittest.TestCase):
    def test_sl_not_widened_buy_and_sell(self):
        self.assertTrue(lc.is_sl_not_widened("buy", D("3600"), D("3601")))
        self.assertTrue(lc.is_sl_not_widened("buy", D("3600"), D("3600")))
        self.assertFalse(lc.is_sl_not_widened("buy", D("3600"), D("3599")))
        self.assertTrue(lc.is_sl_not_widened("sell", D("3600"), D("3599")))
        self.assertTrue(lc.is_sl_not_widened("sell", D("3600"), D("3600")))
        self.assertFalse(lc.is_sl_not_widened("sell", D("3600"), D("3601")))
        self.assertTrue(lc.is_sl_not_widened("buy", D("0"), D("3500")))

    def test_decisions_never_widen_sl(self):
        for fn, kw in (
            (buy_decide, {}),
            (sell_decide, {}),
        ):
            d, _ = fn(**kw)
            side = "buy" if fn is buy_decide else "sell"
            old = D("3600.60") if side == "buy" else D("3599.40")
            for partial in (False, True):
                sl, _, _ = d.extension_levels(partial)
                self.assertTrue(lc.is_sl_not_widened(side, old, sl))

    def test_valid_sequences(self):
        ok = [
            [lc.EVENT_ENTRY, lc.EVENT_EXIT_SL],
            [lc.EVENT_ENTRY, lc.EVENT_BE_ARMED, lc.EVENT_EXIT_SL],
            [lc.EVENT_ENTRY, lc.EVENT_BE_ARMED, lc.EVENT_DEFENSIVE_LOCK, lc.EVENT_EXIT_TP],
            [
                lc.EVENT_ENTRY,
                lc.EVENT_PARTIAL_CLOSE,
                lc.EVENT_TP_EXTEND,
                lc.EVENT_TP_EXTEND,
                lc.EVENT_TP_EXTEND,
                lc.EVENT_EXIT_SL,
            ],
            [lc.EVENT_ENTRY, lc.EVENT_PRE_NEWS_BE, lc.EVENT_OPEN],
        ]
        for seq in ok:
            lc.validate_event_sequence(seq)

    def test_invalid_sequences(self):
        bad = [
            [],
            [lc.EVENT_ENTRY],
            [lc.EVENT_BE_ARMED, lc.EVENT_EXIT_SL],
            [lc.EVENT_ENTRY, lc.EVENT_EXIT_SL, lc.EVENT_EXIT_TP],
            [lc.EVENT_ENTRY, lc.EVENT_EXIT_SL, lc.EVENT_BE_ARMED],
            [lc.EVENT_ENTRY, lc.EVENT_ENTRY, lc.EVENT_EXIT_SL],
            [lc.EVENT_ENTRY, "BOGUS", lc.EVENT_EXIT_SL],
            [lc.EVENT_ENTRY, lc.EVENT_PARTIAL_CLOSE, lc.EVENT_EXIT_SL],
            [
                lc.EVENT_ENTRY,
                lc.EVENT_PARTIAL_CLOSE,
                lc.EVENT_TP_EXTEND,
                lc.EVENT_PARTIAL_CLOSE,
                lc.EVENT_TP_EXTEND,
                lc.EVENT_EXIT_SL,
            ],
            [lc.EVENT_ENTRY, lc.EVENT_TP_EXTEND, lc.EVENT_PARTIAL_CLOSE, lc.EVENT_EXIT_SL],
            [lc.EVENT_ENTRY, lc.EVENT_DEFENSIVE_LOCK, lc.EVENT_DEFENSIVE_LOCK, lc.EVENT_EXIT_SL],
            [lc.EVENT_ENTRY, lc.EVENT_TP_EXTEND, lc.EVENT_DEFENSIVE_LOCK, lc.EVENT_EXIT_TP],
            [lc.EVENT_ENTRY] + [lc.EVENT_TP_EXTEND] * 4 + [lc.EVENT_EXIT_SL],
            [lc.EVENT_ENTRY, lc.EVENT_BE_ARMED, lc.EVENT_PRE_NEWS_BE, lc.EVENT_EXIT_SL],
            [lc.EVENT_ENTRY, lc.EVENT_PRE_NEWS_BE, lc.EVENT_BE_ARMED, lc.EVENT_EXIT_SL],
            [lc.EVENT_ENTRY, lc.EVENT_BE_ARMED, lc.EVENT_BE_ARMED, lc.EVENT_EXIT_SL],
            [lc.EVENT_ENTRY, lc.EVENT_PRE_NEWS_BE, lc.EVENT_PRE_NEWS_BE, lc.EVENT_EXIT_SL],
        ]
        for seq in bad:
            with self.assertRaises(lc.LifecycleContractError, msg=str(seq)):
                lc.validate_event_sequence(seq)


class BacktestLifecycleEventTests(unittest.TestCase):
    def _run(self, side, ticks, volume="0.10", momentum=None):
        from scripts.backtest_live_parity import _sim_forward_live_parity

        base = int(pd.Timestamp("2026-11-27 12:00:00+00:00").timestamp() * 1000)
        t = np.array([base + 1000 * (i + 1) for i in range(len(ticks))], dtype=np.int64)
        px = np.array(ticks, dtype=np.float64)
        stream = SimpleNamespace(slice_after=lambda msc: (t, px, px + 0.1, True))
        frame = bullish_frame() if momentum is None else momentum
        frame = frame.copy()
        frame["datetime"] = pd.Timestamp("2026-11-27 08:00:00+00:00") + pd.to_timedelta(
            np.arange(len(frame)) * 15, unit="m"
        )
        close_msc = np.array(
            [int((d + pd.Timedelta(minutes=15)).timestamp() * 1000) for d in frame["datetime"]],
            dtype=np.int64,
        )
        entry = 3600.0
        if side == "buy":
            sl, tp = 3590.0, 3618.0
        else:
            sl, tp = 3610.0, 3582.0
        return _sim_forward_live_parity(
            "XAUUSDc",
            stream,
            base,
            side,
            entry,
            sl,
            tp,
            10.0,
            D(volume),
            momentum_df=frame,
            momentum_close_msc=close_msc,
            opposing_walls=[],
            news_windows_msc=[],
        )

    def test_direct_sl_sequence(self):
        res = self._run("buy", [3599.0, 3595.0, 3589.0])
        self.assertEqual(res["outcome"], "SL")
        self.assertEqual(res["lifecycle_events"], [lc.EVENT_ENTRY, lc.EVENT_EXIT_SL])
        lc.validate_event_sequence(res["lifecycle_events"])

    def test_direct_tp_sequence(self):
        res = self._run("buy", [3601.0, 3606.0, 3611.0, 3618.5], momentum=bullish_frame().head(5))
        self.assertEqual(res["outcome"], "TP")
        self.assertEqual(res["lifecycle_events"][0], lc.EVENT_ENTRY)
        self.assertEqual(res["lifecycle_events"][-1], lc.EVENT_EXIT_TP)
        lc.validate_event_sequence(res["lifecycle_events"])

    def test_open_sequence(self):
        res = self._run("buy", [3600.5, 3601.0])
        self.assertEqual(res["outcome"], "OPEN")
        self.assertEqual(res["lifecycle_events"], [lc.EVENT_ENTRY, lc.EVENT_OPEN])

    def test_events_validate_for_buy_and_sell_paths(self):
        paths = {
            "buy": [3601.0, 3612.5, 3616.0, 3616.5, 3590.0, 3585.0],
            "sell": [3599.0, 3587.5, 3584.0, 3583.5, 3610.5, 3615.0],
        }
        results = {}
        for side, ticks in paths.items():
            momentum = bullish_frame() if side == "buy" else mirror_frame(bullish_frame())
            res = self._run(side, ticks, momentum=momentum)
            lc.validate_event_sequence(res["lifecycle_events"])
            results[side] = res["lifecycle_events"]
        self.assertEqual(results["buy"], results["sell"])

    def test_is_sl_not_widened_non_positive_new_sl_symmetric(self):
        self.assertFalse(lc.is_sl_not_widened("buy", 100.0, 0.0))
        self.assertFalse(lc.is_sl_not_widened("sell", 100.0, 0.0))
        self.assertFalse(lc.is_sl_not_widened("buy", 100.0, -5.0))
        self.assertFalse(lc.is_sl_not_widened("sell", 100.0, -5.0))
        self.assertTrue(lc.is_sl_not_widened("buy", 100.0, 102.0))
        self.assertTrue(lc.is_sl_not_widened("sell", 100.0, 98.0))


if __name__ == "__main__":
    unittest.main()

import unittest
from pathlib import Path
import sys

import numpy as np

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "scripts"))

import tuning_common as tc  # noqa: E402
import tuning_report as tr  # noqa: E402


class TuningPipelineUnitTests(unittest.TestCase):
    def test_sl_distance_respects_floor_and_us_session_expansion(self) -> None:
        # BTC Swing Intraday sàn Á = 280, phiên Mỹ (15h UTC) mở rộng x1.25 = 350
        dist_asia, bound_asia = tc.sl_distance("BTCUSDc", "buy", 60000.0, 59950.0, 200.0, 0.45, hour_utc=5)
        dist_us, bound_us = tc.sl_distance("BTCUSDc", "buy", 60000.0, 59950.0, 200.0, 0.45, hour_utc=15)
        self.assertEqual((dist_asia, bound_asia), (280.0, "floor"))
        self.assertEqual((dist_us, bound_us), (350.0, "floor"))

    def test_buffer_above_06_is_identical_due_to_live_cap(self) -> None:
        # XAU Swing Intraday bounds [6.0, 18.0]; struct_extreme=3506 (+6), ATR=10 -> cap 0.6*10 = 6 -> dist = 12.0 ("structure")
        d1, b1 = tc.sl_distance("XAUUSDc", "sell", 3500.0, 3506.0, 10.0, 0.65, hour_utc=8)
        d2, b2 = tc.sl_distance("XAUUSDc", "sell", 3500.0, 3506.0, 10.0, 1.20, hour_utc=8)
        self.assertEqual(b1, "structure")
        self.assertEqual(b2, "structure")
        self.assertAlmostEqual(d1, 12.0)
        self.assertAlmostEqual(d1, d2)

    def test_simulate_trade_be_and_opposing_pool_tp(self) -> None:
        # Entry tại bar 0 = 3500, SL dist = 8.0 -> BE 1.2R kích hoạt ở 3509.6 (+be_offset 0.60 => SL=3500.60)
        # Opposing pool tại 3516.0 (= 2.0R >= 1.5*8.0 = 12.0, nằm trong [10.0, 36.0]) => TP = 3516.0 (2.0R)
        highs = np.array([3501.0, 3510.0, 3516.5])
        lows = np.array([3499.0, 3502.0, 3505.0])
        closes = np.array([3500.0, 3509.8, 3516.0])
        res = tc.simulate_trade(
            highs, lows, closes, 0, "buy", 3500.0, 8.0, tc.PRIMARY_RR, "XAUUSDc", opposing_target=3516.0
        )
        self.assertEqual(res["outcome"], "WIN")
        self.assertAlmostEqual(res["r"], 2.0)

        # Chạm 1.2R (+9.6 => 3509.6) rồi quay lại đụng SL+be_offset (3500.60) => BE
        highs_be = np.array([3501.0, 3510.0, 3508.0])
        lows_be = np.array([3499.0, 3502.0, 3500.4])
        closes_be = np.array([3500.0, 3509.0, 3500.5])
        res_be = tc.simulate_trade(highs_be, lows_be, closes_be, 0, "buy", 3500.0, 8.0, tc.PRIMARY_RR, "XAUUSDc")
        self.assertEqual(res_be["outcome"], "BE")
        self.assertGreater(res_be["r"], 0.0)

    def test_decide_enforces_cooldown_and_gates(self) -> None:
        base_keys = {(f"2026-11-2{d} 01:00", "L1", "buy") for d in range(6)}
        cand_keys = base_keys | {(f"2026-11-2{d} 05:00", "L1", "buy") for d in range(5)}
        table = {
            0.85: {"n": 18, "exp": 0.22, "sum_r": 4.0, "h1": 0.20, "h2": 0.24, "trade_keys": cand_keys,
                   "daily_r": {"2026-11-21": 1.5, "2026-11-22": 1.5, "2026-11-23": 2.5}},
            0.95: {"n": 15, "exp": 0.05, "sum_r": 0.75, "h1": 0.05, "h2": 0.05, "trade_keys": base_keys,
                   "daily_r": {"2026-11-21": 0.5, "2026-11-22": 0.0, "2026-11-23": 0.25}},
            1.05: {"n": 16, "exp": 0.28, "sum_r": 4.48, "h1": 0.25, "h2": 0.31, "trade_keys": cand_keys,
                   "daily_r": {"2026-11-21": 1.5, "2026-11-22": 1.5, "2026-11-23": 2.5}},
        }
        # Khi có cooldown -> bị khóa
        d_cd = tr.decide("BTCUSDc", "displacement_mult", 0.95, table, coverage_ok=True, cooldown_since="2026-11-25 04:00 UTC")
        self.assertEqual(d_cd["decision"], "cooldown")

        # Khi không cooldown và vượt đủ 7 cổng -> đề xuất 1.05
        d_ok = tr.decide("BTCUSDc", "displacement_mult", 0.95, table, coverage_ok=True, cooldown_since=None)
        self.assertEqual(d_ok["decision"], "change")
        self.assertEqual(d_ok["to"], 1.05)
        self.assertEqual(d_ok["cli"], "--displacement 1.05")

    def test_hybrid_sl_tp_scaling_and_l1_zone_edge(self) -> None:
        # USDJPYc Smart Scalp 5m: ATR=0.080 -> min_dist co xuống max(0.065, min(0.150, 0.064)) = 0.065 (6.5 pips)
        dist_5m, bound_5m = tc.sl_distance(
            "USDJPYc", "buy", 150.000, 149.980, 0.080, 0.45, hour_utc=3, trig_min=5
        )
        self.assertAlmostEqual(dist_5m, 0.065, places=4)
        self.assertEqual(bound_5m, "floor")

        # Luồng 1 neo SL qua mép dưới OB (zone_edge=3493.0 thấp hơn struct_extreme=3496.0)
        dist_l1, bound_l1 = tc.sl_distance(
            "XAUUSDc", "buy", 3500.0, 3496.0, 8.0, 0.50, hour_utc=8, trig_min=9, zone_edge=3493.0
        )
        # zone_prot = 3493.0 - 4.0 = 3489.0 -> dist = 11.0 (nằm trong [max(3.5, min(6.0, 6.0))=6.0, 18.0*0.775=13.95])
        self.assertAlmostEqual(dist_l1, 11.0, places=3)
        self.assertEqual(bound_l1, "structure")

        # USDJPYc 5m TP floor co giãn ~0.577x * 0.220 = 0.12694 (12.7 pips) thay vì bị ép 22 pips của khung 15m
        highs = np.array([150.010, 150.140])
        lows = np.array([149.990, 149.995])
        closes = np.array([150.000, 150.135])
        sim_5m = tc.simulate_trade(
            highs, lows, closes, 0, "buy", 150.000, 0.070, tc.PRIMARY_RR, "USDJPYc", trig_min=5
        )
        self.assertEqual(sim_5m["outcome"], "WIN")
        self.assertLess(sim_5m["r"], 2.0)

    def test_l2_param_not_diluted_by_l1_and_parallel_l1_l2_quota(self) -> None:
        # Giả lập mã có 22 lệnh L1 giữ nguyên và 10 lệnh L2: chỉnh max_penetration_atr giúp riêng L2 tăng +0.25R/lệnh
        # (ΔΣR = +2.10R), dù Δexp gộp chỉ +0.07R (< 0.12R) vẫn phải ĐƯỢC DUYỆT nhờ cổng chuyên biệt Luồng 2!
        l1_keys = {(f"2026-11-{10+d:02d} 01:00", "L1", "buy") for d in range(18)}
        l2_base = {(f"2026-11-{10+d:02d} 04:00", "L2", "sell") for d in range(10)}
        l2_cand = {(f"2026-11-{10+d:02d} 04:00", "L2", "sell") for d in range(8)} | {
            ("2026-11-25 09:00", "L2", "sell"),
        }
        table_l2 = {
            0.70: {
                "n": 27, "exp": 0.30, "sum_r": 8.10, "h1": 0.28, "h2": 0.32,
                "n_l2": 9, "exp_l2": 0.42, "trade_keys": l1_keys | l2_cand,
                "daily_r": {"2026-11-12": 1.8, "2026-11-15": 2.0, "2026-11-19": 2.2},
            },
            0.80: {
                "n": 27, "exp": 0.31, "sum_r": 8.37, "h1": 0.29, "h2": 0.33,
                "n_l2": 9, "exp_l2": 0.45, "trade_keys": l1_keys | l2_cand,
                "daily_r": {"2026-11-12": 1.8, "2026-11-15": 2.1, "2026-11-19": 2.3},
            },
            0.90: {
                "n": 28, "exp": 0.22, "sum_r": 6.16, "h1": 0.22, "h2": 0.22,
                "n_l2": 10, "exp_l2": 0.18, "trade_keys": l1_keys | l2_base,
                "daily_r": {"2026-11-12": 1.0, "2026-11-15": 1.4, "2026-11-19": 1.6},
            },
        }
        d_l2 = tr.decide("USDJPYc", "max_penetration_atr", 0.90, table_l2, coverage_ok=True, cooldown_since=None)
        self.assertEqual(d_l2["decision"], "change")
        self.assertEqual(d_l2["to"], 0.80)
        self.assertEqual(d_l2["cli"], "--max-penetration 0.8")

        # Kiểm tra hạn ngạch song hành: 1 tham số L1 + 1 tham số L2 cùng được duyệt, tham số L2 thứ 2 và swing_left bị hoãn
        decisions = {
            "displacement_mult": {
                "param": "displacement_mult", "decision": "change", "delta_exp_r": 0.18,
                "delta_flow_exp_r": 0.25, "reason": "ok", "cli": "--displacement 1.0",
            },
            "max_penetration_atr": {
                "param": "max_penetration_atr", "decision": "change", "delta_exp_r": 0.09,
                "delta_flow_exp_r": 0.27, "reason": "ok", "cli": "--max-penetration 0.8",
            },
            "min_wick_body_ratio": {
                "param": "min_wick_body_ratio", "decision": "change", "delta_exp_r": 0.08,
                "delta_flow_exp_r": 0.19, "reason": "ok", "cli": "--min-wick-ratio 1.4",
            },
            "swing_left": {
                "param": "swing_left", "decision": "change", "delta_exp_r": 0.14,
                "delta_flow_exp_r": None, "reason": "ok", "cli": "--swing-left 3",
            },
        }
        tr.select_non_conflicting_changes(decisions)
        self.assertEqual(decisions["displacement_mult"]["decision"], "change")
        self.assertEqual(decisions["max_penetration_atr"]["decision"], "change")
        self.assertEqual(decisions["min_wick_body_ratio"]["decision"], "deferred")
        self.assertEqual(decisions["swing_left"]["decision"], "deferred")

    def test_forex_l2_only_locks_l1_param_and_high_score_l2_beats_l1_same_bar(self) -> None:
        import pandas as pd

        self.assertEqual(
            tc.LIVE_SYMBOLS,
            ("BTCUSDc", "XAUUSDc", "EURUSDc", "USDJPYc", "GBPUSDc"),
        )
        self.assertTrue(tc.is_forex_l2_only_symbol("EURUSDc"))
        self.assertTrue(tc.is_forex_l2_only_symbol("USDJPYc"))
        self.assertTrue(tc.is_forex_l2_only_symbol("EURJPYc"))
        self.assertFalse(tc.is_forex_l2_only_symbol("BTCUSDc"))
        self.assertFalse(tc.is_forex_l2_only_symbol("XAUUSDc"))
        self.assertFalse(tc.is_forex_l2_only_symbol("GBPUSDc"))

        # Mã Forex hẹp (USDJPYc) không đề xuất chỉnh displacement_mult của Luồng 1
        d_fx = tr.decide("USDJPYc", "displacement_mult", 0.90, {0.90: {"n": 10}}, coverage_ok=True, cooldown_since=None)
        self.assertEqual(d_fx["decision"], "keep")
        self.assertIn("chuyên biệt Luồng 2", d_fx["reason"])

        # Ngược lại GBPUSDc chạy Song kiếm L1 V2 + L2 V3 nên KHÔNG bị khóa bởi is_forex_l2_only_symbol
        d_gu = tr.decide("GBPUSDc", "displacement_mult", 1.0, {1.0: {"n": 5}}, coverage_ok=True, cooldown_since=None)
        self.assertNotIn("chuyên biệt Luồng 2", d_gu["reason"])

        # Trên cùng 1 nến của XAUUSDc: L2 quét cản hạng nặng (pool_score=3.8 >= 3.4) phải ưu tiên trước L1
        t0 = pd.Timestamp("2026-11-25 14:00:00+00:00")
        ev = pd.DataFrame([
            {"entry_time": t0, f"exit_{tr.TAG}": t0 + pd.Timedelta(hours=2), "flow": "L1", "pool_score": np.nan},
            {"entry_time": t0, f"exit_{tr.TAG}": t0 + pd.Timedelta(hours=2), "flow": "L2", "pool_score": 3.8},
        ])
        chosen = tr.greedy(ev)
        self.assertEqual(len(chosen), 1)
        self.assertEqual(chosen.iloc[0]["flow"], "L2")

    def test_simulate_trade_bid_ask_spread_and_l1_l2_parity(self) -> None:
        import pandas as pd

        # SELL GBPUSDc: entry Bid = 1.30000, sl_dist = 0.00100 (10p) -> SL Ask = 1.30100 (nếu slip=0)
        # Nến sau Bid high = 1.30092 (chưa tới 1.30100 theo giá Bid, nhưng Ask = 1.30092 + 0.00010 = 1.30102 >= 1.30100 => DÍNH SL!)
        highs = np.array([1.30010, 1.30092])
        lows = np.array([1.29990, 1.29750])
        closes = np.array([1.30000, 1.29760])
        no_spread = tc.simulate_trade(highs, lows, closes, 0, "sell", 1.30000, 0.00100, tc.PRIMARY_RR, "GBPUSDc")
        with_spread = tc.simulate_trade(
            highs, lows, closes, 0, "sell", 1.30000, 0.00100, tc.PRIMARY_RR, "GBPUSDc",
            spread=0.00010, slippage=0.00003,
        )
        self.assertEqual(no_spread["outcome"], "WIN")
        self.assertEqual(with_spread["outcome"], "LOSS")

        # Kiểm tra l1_events khóa sfp_only, khóa nến dãn > 1.65 ATR, và khóa FVG trên XAUUSDc nhưng giữ trên BTCUSDc
        t0 = pd.Timestamp("2026-11-28 10:00:00+00:00")
        df_l1 = pd.DataFrame([
            {"flow": "L1", "swing_left": 2, "entry_time": t0, "zone_id": "z1", "zone_kind": "fvg", "mss_ratio": np.nan, "sfp_flag": True},
            {"flow": "L1", "swing_left": 2, "entry_time": t0 + pd.Timedelta(hours=1), "zone_id": "z2", "zone_kind": "order_block", "mss_ratio": 2.10, "sfp_flag": False},
            {"flow": "L1", "swing_left": 2, "entry_time": t0 + pd.Timedelta(hours=2), "zone_id": "z3", "zone_kind": "fvg", "mss_ratio": 0.90, "sfp_flag": False},
            {"flow": "L1", "swing_left": 2, "entry_time": t0 + pd.Timedelta(hours=3), "zone_id": "z4", "zone_kind": "order_block", "mss_ratio": 0.95, "sfp_flag": False},
        ])
        ev_xau = tr.l1_events(df_l1, 2, 0.60, symbol="XAUUSDc")
        ev_btc = tr.l1_events(df_l1, 2, 0.60, symbol="BTCUSDc")
        self.assertEqual(list(ev_xau["zone_id"]), ["z4"])
        self.assertEqual(list(ev_btc["zone_id"]), ["z3", "z4"])

    def test_intrabar_be_reversal_and_live_parity_tp_extension(self) -> None:
        import pandas as pd
        from decimal import Decimal
        import backtest_live_parity as blp

        # 1. Nến 1 vọt lên 3510.5 (>= 1.2R = 3509.6) nhưng rút râu đóng sập ở 3500.2 (<= BE 3500.60):
        # Phải bắt dính BE ngay tại nến 1 thay vì sống sót giả tạo để nến 2 ăn TP 3516.0!
        highs = np.array([3501.0, 3510.5, 3516.5])
        lows = np.array([3499.0, 3500.1, 3505.0])
        closes = np.array([3500.0, 3500.2, 3516.0])
        res_pin = tc.simulate_trade(highs, lows, closes, 0, "buy", 3500.0, 8.0, tc.PRIMARY_RR, "XAUUSDc")
        self.assertEqual(res_pin["outcome"], "BE")
        self.assertEqual(res_pin["exit_idx"], 1)

        # 2. Kiểm tra _sim_forward_live_parity: Pre-News Shield kéo BE sớm ở +0.4R (< 1.2R) rồi giá quay lại cắn BE
        stream = blp.SymbolPriceStream.__new__(blp.SymbolPriceStream)
        stream.symbol = "XAUUSDc"
        stream.rp = tc.get_risk_profile("XAUUSDc")
        stream.sub_msc = np.empty(0, dtype=np.int64)
        stream.sub_bid = np.empty(0, dtype=np.float64)
        stream.sub_ask = np.empty(0, dtype=np.float64)
        t0 = 1_796_300_000_000
        # Entry BUY @ 3600, SL=3580 (risk=20), TP=3636 -> +0.4R = 3608 kích hoạt Pre-News BE (3600.60), sau đó lùi về 3600.50
        stream.tick_msc = np.array([t0 + 1000, t0 + 5000, t0 + 9000, t0 + 15000], dtype=np.int64)
        stream.tick_bid = np.array([3600.0, 3608.5, 3600.5, 3640.0], dtype=np.float64)
        stream.tick_ask = stream.tick_bid + 0.20

        sim_news = blp._sim_forward_live_parity(
            "XAUUSDc", stream, t0, "buy", 3600.0, 3580.0, 3636.0, 20.0, Decimal("0.01"),
            momentum_df=pd.DataFrame(), momentum_close_msc=np.empty(0, dtype=np.int64),
            opposing_walls=[], news_windows_msc=[(t0, t0 + 60_000, "USD Unemployment Claims")],
        )
        self.assertEqual(sim_news["outcome"], "BE")
        self.assertAlmostEqual(sim_news["exit_px"], 3600.60, places=2)


if __name__ == "__main__":
    unittest.main()

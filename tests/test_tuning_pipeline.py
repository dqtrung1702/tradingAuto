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
        d_l2 = tr.decide("EURUSDc", "max_penetration_atr", 0.90, table_l2, coverage_ok=True, cooldown_since=None)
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
            ("BTCUSDc", "XAUUSDc", "EURUSDc", "USDJPYc", "GBPUSDc", "USTECc", "USOILc"),
        )
        self.assertTrue(tc.is_forex_l2_only_symbol("EURUSDc"))
        self.assertTrue(tc.is_forex_l2_only_symbol("USDJPYc"))
        self.assertTrue(tc.is_forex_l2_only_symbol("EURJPYc"))
        self.assertFalse(tc.is_forex_l2_only_symbol("BTCUSDc"))
        self.assertFalse(tc.is_forex_l2_only_symbol("XAUUSDc"))
        self.assertFalse(tc.is_forex_l2_only_symbol("GBPUSDc"))

        # Mã Forex L2-only (EURUSDc) không đề xuất chỉnh displacement_mult của Luồng 1
        d_fx = tr.decide("EURUSDc", "displacement_mult", 0.90, {0.90: {"n": 10}}, coverage_ok=True, cooldown_since=None)
        self.assertEqual(d_fx["decision"], "keep")
        self.assertIn("chuyên biệt Luồng 2", d_fx["reason"])

        # Mã Forex L1-only (USDJPYc) khóa mọi tham số Luồng 2 vì L2 đã bị loại bỏ
        d_jpy_l2 = tr.decide("USDJPYc", "max_penetration_atr", 0.90, {0.90: {"n": 10}}, coverage_ok=True, cooldown_since=None)
        self.assertEqual(d_jpy_l2["decision"], "keep")
        self.assertIn("L2 đã bị loại bỏ", d_jpy_l2["reason"])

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

        # Kiểm tra l1_events khóa sfp_only, khóa nến dãn > 1.65 ATR, khóa FVG rỗng nhưng mở Composite POI (breaker_ob/ifvg) trên XAUUSDc X1, chỉ giữ OB trên GBPUSDc, và giữ OB+FVG trên BTCUSDc
        t0 = pd.Timestamp("2026-11-28 10:00:00+00:00")
        df_l1 = pd.DataFrame([
            {"flow": "L1", "swing_left": 2, "entry_time": t0, "zone_id": "z1", "zone_kind": "fvg", "mss_ratio": np.nan, "sfp_flag": True},
            {"flow": "L1", "swing_left": 2, "entry_time": t0 + pd.Timedelta(hours=1), "zone_id": "z2", "zone_kind": "order_block", "mss_ratio": 2.10, "sfp_flag": False},
            {"flow": "L1", "swing_left": 2, "entry_time": t0 + pd.Timedelta(hours=2), "zone_id": "z3", "zone_kind": "fvg", "mss_ratio": 0.90, "sfp_flag": False},
            {"flow": "L1", "swing_left": 2, "entry_time": t0 + pd.Timedelta(hours=3), "zone_id": "z4", "zone_kind": "order_block", "mss_ratio": 0.95, "sfp_flag": False},
            {"flow": "L1", "swing_left": 2, "entry_time": t0 + pd.Timedelta(hours=4), "zone_id": "z5", "zone_kind": "breaker_ob", "mss_ratio": 0.85, "sfp_flag": False},
        ])
        ev_xau = tr.l1_events(df_l1, 2, 0.60, symbol="XAUUSDc")
        ev_gbp = tr.l1_events(df_l1, 2, 0.60, symbol="GBPUSDc")
        ev_btc = tr.l1_events(df_l1, 2, 0.60, symbol="BTCUSDc")
        self.assertEqual(list(ev_xau["zone_id"]), ["z4"])  # X1 chỉ còn Strong OB (Breaker tách sang X4)
        self.assertEqual(list(ev_gbp["zone_id"]), ["z4"])
        self.assertEqual(list(ev_btc["zone_id"]), ["z3", "z4", "z5"])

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
        self.assertAlmostEqual(sim_news["final_sl"], 3600.60, places=2)
        self.assertAlmostEqual(sim_news["exit_px"], 3600.50, places=2)

    def test_decide_chronological_holdout_oos_gate_and_zero_leakage(self) -> None:
        base_days = {f"2026-12-0{d}": 0.1 for d in range(1, 6)}
        better_days = {f"2026-12-0{d}": 0.4 for d in range(1, 6)}
        all_keys = {(f"2026-12-0{i} 00:00:00", "L1", "buy") for i in range(1, 7)}
        cur_row = {
            "n": 18, "exp": 0.10, "sum_r": 1.8, "h1": 0.10, "h2": 0.10,
            "n_l1": 10, "exp_l1": 0.10, "n_l2": 8, "exp_l2": 0.10,
            "trade_keys": set(), "daily_r": base_days,
            "train_n": 12, "train_exp": 0.10, "train_exp_l1": 0.10, "train_exp_l2": 0.10,
            "oos_n": 6, "oos_exp": 0.15, "oos_sum_r": 0.90,
        }
        cand_row = {
            "n": 18, "exp": 0.35, "sum_r": 6.3, "h1": 0.35, "h2": 0.35,
            "n_l1": 10, "exp_l1": 0.35, "n_l2": 8, "exp_l2": 0.35,
            "trade_keys": all_keys, "daily_r": better_days,
            "train_n": 12, "train_exp": 0.45, "train_exp_l1": 0.45, "train_exp_l2": 0.45,
            "oos_n": 6, "oos_exp": 0.25, "oos_sum_r": 1.50,
        }

        # Case A: insufficient OOS sample (oos_n < 2) must stay keep
        cand_sparse_oos = {**cand_row, "oos_n": 1}
        res_sparse = tr.decide(
            "XAUUSDc", "swing_left", 3.0,
            {3.0: cur_row, 4.0: cand_sparse_oos},
            coverage_ok=True, cooldown_since=None,
        )
        self.assertEqual(res_sparse["decision"], "keep")
        self.assertTrue(any("chưa đủ bằng chứng" in item for item in res_sparse["failed"]))

        # Case B: wins Train & overall exp, but fails OOS expectation gate -> keep
        cand_overfit = {**cand_row, "oos_exp": -0.20, "oos_sum_r": -1.20}
        res_overfit = tr.decide(
            "XAUUSDc", "swing_left", 3.0,
            {3.0: cur_row, 4.0: cand_overfit},
            coverage_ok=True, cooldown_since=None,
        )
        self.assertEqual(res_overfit["decision"], "keep")
        self.assertTrue(any("Holdout 30%" in item for item in res_overfit["failed"]))

        # Case C & D: both pass OOS gate; selection picks higher Train exp (cand_a) without peeking OOS exp
        cand_a = dict(cand_row)
        cand_b = {
            **cand_row,
            "train_exp": 0.30, "train_exp_l1": 0.30, "train_exp_l2": 0.30,
            "oos_exp": 0.50, "oos_sum_r": 3.0, "exp": 0.37, "sum_r": 6.6,
        }
        res_pass = tr.decide(
            "XAUUSDc", "swing_left", 3.0,
            {2.0: cand_b, 3.0: cur_row, 4.0: cand_a},
            coverage_ok=True, cooldown_since=None,
        )
        self.assertEqual(res_pass["decision"], "change")
        self.assertEqual(res_pass["to"], 4)

    def test_xau_l2_enforces_symbol_profile_min_score_and_independent_l2_swing_left(self) -> None:
        import pandas as pd

        t0 = pd.Timestamp("2026-12-02 14:00:00+00:00")
        df_cand = pd.DataFrame([
            {
                "flow": "L1", "swing_left": 2, "entry_time": t0, f"exit_{tr.TAG}": t0 + pd.Timedelta(hours=1),
                f"out_{tr.TAG}": "WIN", f"r_{tr.TAG}": 1.6, "zone_id": "ob1", "zone_kind": "order_block",
                "mss_ratio": 0.85, "sfp_flag": False, "tol": -1.0, "pool_score": np.nan,
                "pen_atr": np.nan, "wick_ratio": np.nan, "wick_range": np.nan, "priority": 1, "wick_abs": 0.0,
                "side": "buy",
            },
            {
                "flow": "L2", "swing_left": 3, "entry_time": t0 + pd.Timedelta(hours=3),
                f"exit_{tr.TAG}": t0 + pd.Timedelta(hours=4), f"out_{tr.TAG}": "LOSS", f"r_{tr.TAG}": -1.0,
                "zone_id": "", "zone_kind": "", "mss_ratio": np.nan, "sfp_flag": False,
                "tol": -1.0, "pool_score": 2.75, "pen_atr": 0.35, "wick_ratio": 1.5, "wick_range": 0.45,
                "priority": 1, "wick_abs": 3.0, "side": "buy",
            },
            {
                "flow": "L2", "swing_left": 3, "entry_time": t0 + pd.Timedelta(hours=6),
                f"exit_{tr.TAG}": t0 + pd.Timedelta(hours=7), f"out_{tr.TAG}": "WIN", f"r_{tr.TAG}": 1.6,
                "zone_id": "", "zone_kind": "", "mss_ratio": np.nan, "sfp_flag": False,
                "tol": -1.0, "pool_score": 3.20, "pen_atr": 0.35, "wick_ratio": 1.5, "wick_range": 0.45,
                "priority": 1, "wick_abs": 4.0, "side": "sell",
            },
        ])
        # XAUUSDc: L1 dùng swing_left=2, L2 dùng l2_swing_left=3 & l2_default_min_pool_score=3.0 (bỏ kèo 2.75đ)
        m_xau, chosen_xau = tr.evaluate(
            df_cand,
            {
                "swing_left": 2, "l2_swing_left": 3, "displacement_mult": 0.60,
                "max_penetration_atr": 0.85, "min_wick_body_ratio": 1.25, "eqh_tolerance_atr": 0.12,
            },
            mid=None,
            symbol="XAUUSDc",
        )
        self.assertEqual(m_xau["n_l1"], 1)
        self.assertEqual(m_xau["n_l2"], 1)
        self.assertEqual(len(chosen_xau), 2)
        # EURUSDc (base_min_pool_score=2.50): cùng tập L2 ở swing_left=3 sẽ giữ cả 2 kèo 2.75đ và 3.20đ
        ev_eur = tr.l2_events(df_cand, 3, 0.12, 1.0, 1.2, symbol="EURUSDc")
        self.assertEqual(len(ev_eur), 2)

    def test_specialized_11_flows_window_sl_bounds_gates_and_atomic_update(self) -> None:
        from datetime import datetime, timezone
        import json
        import tempfile
        import pandas as pd
        import update_smc_params as usp

        cfgs = {c.flow_id: c for c in tc.load_specialized_flow_configs()}
        self.assertEqual(
            set(cfgs),
            {"X1", "X2", "X3", "X4", "X5", "X6", "X7", "X8", "X9", "X10", "X11", "B1", "B2", "B3", "B4", "B5", "B6", "B7", "B8", "B9", "B10", "B11", "B12", "T1", "O1", "O2", "O3", "E1", "E2", "E3", "G1", "G2", "G4", "J1"},
        )
        for fid_fast in ("X2", "X4", "X6", "X9", "X10", "X11", "B3", "B7", "B8", "B11", "B12", "T1", "O1", "O2", "O3"):
            w_d = tc.specialized_flow_window_days(cfgs[fid_fast].trigger_tf, 14)
            self.assertEqual(w_d, 14)
            self.assertEqual(tc.min_trading_days_for_window(w_d), 9.0)
        for fid_15m in ("X3", "X7", "X8", "B2", "B4", "B5", "B6", "B9", "B10", "E2", "E3", "G2", "G4", "J1"):
            w_d = tc.specialized_flow_window_days(cfgs[fid_15m].trigger_tf, 14)
            self.assertEqual(w_d, 28)
            self.assertEqual(tc.min_trading_days_for_window(w_d), 17.1)

        x6 = cfgs["X6"]
        spec_x6 = tc.flow_sl_tp_spec(
            x6, "buy", 3600.0, 3598.0, 3600.0, 3597.5, 3601.0, atr_value=3.0, hour_utc=8, is_sfp=True
        )
        self.assertIsNotNone(spec_x6)
        sl_d, bnd, tp_fl, tp_ce = spec_x6
        self.assertEqual((sl_d, bnd, tp_fl, tp_ce), (12.0, "floor", 15.0, 32.5))
        spec_x6_high_vol = tc.flow_sl_tp_spec(
            x6, "buy", 5400.0, 5397.0, 5400.0, 5396.5, 5401.0,
            atr_value=4.5, hour_utc=8, is_sfp=True, regime_atr_15m=8.90 * 1.5,
        )
        self.assertIsNotNone(spec_x6_high_vol)
        self.assertEqual(spec_x6_high_vol, (18.0, "floor", 22.5, 48.75))
        spec_chase = tc.flow_sl_tp_spec(
            x6, "buy", 3600.0, 3580.0, 3600.0, 3580.0, 3601.0, atr_value=3.0, hour_utc=8, is_sfp=True
        )
        self.assertIsNone(spec_chase)

        base_days = {f"2026-12-0{d}": 0.1 for d in range(1, 6)}
        better_days = {f"2026-12-0{d}": 0.5 for d in range(1, 6)}
        k_base = {(f"2026-12-0{i} 01:00", "X6", "buy") for i in range(1, 6)}
        k_cand = k_base | {(f"2026-12-0{i} 03:00", "X6", "sell") for i in range(1, 5)}
        cur_m = {
            "n": 10, "exp": 0.10, "sum_r": 1.00, "h1": 0.10, "h2": 0.10,
            "trade_keys": k_base, "daily_r": base_days,
            "train_n": 7, "train_exp": 0.10, "oos_n": 3, "oos_exp": 0.10,
        }
        cand_m = {
            "n": 10, "exp": 0.32, "sum_r": 3.20, "h1": 0.30, "h2": 0.34,
            "trade_keys": k_cand, "daily_r": better_days,
            "train_n": 7, "train_exp": 0.35, "oos_n": 3, "oos_exp": 0.25,
        }
        tbl = {0.75: cand_m, 0.85: cur_m, 0.95: {**cand_m, "train_exp": 0.28, "exp": 0.28, "sum_r": 2.80}}
        d_x6 = tr.decide_specialized_flow(
            x6, "max_penetration_atr", 0.85, tbl, coverage_ok=True, min_cov_days=9.0, cooldown_since=None
        )
        self.assertEqual(d_x6["decision"], "change")
        self.assertEqual(d_x6["to"], 0.75)
        self.assertEqual(d_x6["cli"], "--flow X6 --max-penetration 0.75")

        decs_multi = {
            "max_penetration_atr": dict(d_x6),
            "min_wick_body_ratio": {
                **d_x6, "param": "min_wick_body_ratio", "delta_exp_r": 0.16, "cli": "--flow X6 --min-wick-ratio 1.4",
            },
        }
        tr.select_single_flow_change(decs_multi, "X6")
        self.assertEqual(decs_multi["max_penetration_atr"]["decision"], "change")
        self.assertEqual(decs_multi["min_wick_body_ratio"]["decision"], "deferred")

        with tempfile.TemporaryDirectory() as tmp:
            tmp_dir = Path(tmp)
            cfg_json = tmp_dir / "exp_flows.json"
            chg_jsonl = tmp_dir / "param_changes.jsonl"
            res_upd = usp.update_specialized_flow_params(
                flow_id="X6",
                symbol="XAUUSDc",
                max_penetration_atr=0.75,
                config_path=cfg_json,
                changes_path=chg_jsonl,
                api_url="http://127.0.0.1:9",
            )
            self.assertEqual(res_upd["flow"], "X6")
            self.assertEqual(res_upd["new"]["max_penetration_atr"], 0.75)
            saved_json = json.loads(cfg_json.read_text(encoding="utf-8"))
            self.assertEqual(saved_json["X6"]["max_penetration_atr"], 0.75)

            orig_changes_path = tr.PARAM_CHANGES_PATH
            try:
                tr.PARAM_CHANGES_PATH = chg_jsonl
                cds = tr.active_cooldowns(datetime.now(timezone.utc))
            finally:
                tr.PARAM_CHANGES_PATH = orig_changes_path
            self.assertIn(("XAUUSDC:X6", "max_penetration_atr"), cds)
            self.assertNotIn(("XAUUSDC", "max_penetration_atr"), cds)

            from app.experimental_flows import load_all_flow_overrides

            ssot_db = tmp_dir / "ssot_tuning.sqlite3"
            res_db = usp.update_specialized_flow_params(
                flow_id="B5",
                symbol="BTCUSDc",
                displacement_mult=0.65,
                db_path=ssot_db,
                changes_path=tmp_dir / "pc_db.jsonl",
                api_url="http://127.0.0.1:9",
            )
            self.assertEqual(res_db["flow"], "B5")
            self.assertEqual(load_all_flow_overrides(ssot_db)["B5"]["displacement_mult"], 0.65)
            self.assertFalse(res_db["seed_synced"])
            self.assertIsNone(res_db["seed_path"])

        import tuning_build_dataset as tbd

        idx_t = pd.date_range("2026-11-20", periods=130, freq="15min", tz="UTC")
        wave = 3500.0 + 12.0 * np.sin(np.linspace(0, 8 * np.pi, len(idx_t))) + np.linspace(0, 15.0, len(idx_t))
        df_t = pd.DataFrame({
            "datetime": idx_t,
            "open": wave - 1.5,
            "high": wave + 4.5,
            "low": wave - 4.5,
            "close": wave + 1.5,
            "volume": 100.0,
        })
        df_s = df_t.set_index("datetime").resample("1h").agg(
            {"open": "first", "high": "max", "low": "min", "close": "last", "volume": "sum"}
        ).dropna().reset_index()
        df_m = df_t.set_index("datetime").resample("4h").agg(
            {"open": "first", "high": "max", "low": "min", "close": "last", "volume": "sum"}
        ).dropna().reset_index()
        emit_cut = idx_t[70]
        for sample_fid in ("B3", "X6", "X7", "X8", "X2", "X3", "B4", "B5", "B6", "B7"):
            rows_rep = tbd.replay_specialized_flow(
                cfgs[sample_fid], (df_t, df_s, df_m), cfgs[sample_fid].swing_left, [0.12], emit_cut
            )
            self.assertIsInstance(rows_rep, list)

    def test_update_smc_params_syncs_flows_seed_atomically(self) -> None:
        import json
        import tempfile
        import update_smc_params as usp
        from app.experimental_flows import load_all_flow_overrides

        with tempfile.TemporaryDirectory() as tmp:
            tmp_dir = Path(tmp)
            seed = tmp_dir / "flows_seed.json"
            seed.write_text(json.dumps({"B5": {"flow_id": "B5", "displacement_mult": 0.5}, "X9": {"keep": 1}}), encoding="utf-8")
            db = tmp_dir / "ssot.sqlite3"
            res = usp.update_specialized_flow_params(
                flow_id="B5", symbol="BTCUSDc", displacement_mult=0.65, db_path=db, seed_path=seed,
                changes_path=tmp_dir / "pc.jsonl", api_url="http://127.0.0.1:9",
            )
            self.assertTrue(res["seed_synced"])
            self.assertEqual(res["seed_flows"], ["B5"])
            saved = json.loads(seed.read_text(encoding="utf-8"))
            self.assertEqual(saved["B5"]["displacement_mult"], 0.65)
            self.assertEqual(saved["B5"], res["new"])
            self.assertEqual(saved["X9"], {"keep": 1})
            self.assertEqual(load_all_flow_overrides(db)["B5"]["displacement_mult"], 0.65)
            self.assertFalse((tmp_dir / "flows_seed.json.tmp").exists())

            before = seed.read_text(encoding="utf-8")
            res_noop = usp.update_specialized_flow_params(
                flow_id="B5", symbol="BTCUSDc", db_path=db, seed_path=seed,
                changes_path=tmp_dir / "pc.jsonl", api_url="http://127.0.0.1:9",
            )
            self.assertFalse(res_noop["seed_synced"])
            self.assertEqual(seed.read_text(encoding="utf-8"), before)

            seed.write_text("[]", encoding="utf-8")
            res_bad = usp.update_specialized_flow_params(
                flow_id="B5", symbol="BTCUSDc", displacement_mult=0.7, db_path=db, seed_path=seed,
                changes_path=tmp_dir / "pc.jsonl", api_url="http://127.0.0.1:9",
            )
            self.assertFalse(res_bad["seed_synced"])
            self.assertIn("ValueError", res_bad["seed_error"])
            self.assertEqual(load_all_flow_overrides(db)["B5"]["displacement_mult"], 0.7)
            self.assertEqual(seed.read_text(encoding="utf-8"), "[]")
            self.assertIn("LỖI", usp._seed_status_line(res_bad))

            fresh = tmp_dir / "sub" / "new_seed.json"
            info = usp.sync_seed_flow_configs(fresh, {"x1": {"a": 1}})
            self.assertTrue(info["seed_synced"])
            self.assertEqual(json.loads(fresh.read_text(encoding="utf-8")), {"X1": {"a": 1}})
            self.assertFalse(usp.sync_seed_flow_configs(None, {"X1": {}})["seed_synced"])
            self.assertFalse(usp.sync_seed_flow_configs(fresh, {})["seed_synced"])
            self.assertEqual(usp._resolve_seed_target(None, None), usp.DEFAULT_SEED_PATH)
            self.assertIsNone(usp._resolve_seed_target(None, db))
            self.assertEqual(usp._resolve_seed_target(fresh, db), fresh)

            core_seed = tmp_dir / "core_seed.json"
            core_seed.write_text("{}", encoding="utf-8")
            res_core = usp.update_params(
                symbol="XAUUSDc", displacement_mult=0.6, db_path=tmp_dir / "core.sqlite3",
                seed_path=core_seed, api_url="http://127.0.0.1:9", log_cooldown=False,
            )
            core_saved = json.loads(core_seed.read_text(encoding="utf-8"))
            self.assertTrue(res_core["seed_synced"])
            self.assertEqual(core_saved["X1"]["displacement_mult"], 0.6)
            res_core_noop = usp.update_params(
                symbol="XAUUSDc", db_path=tmp_dir / "core.sqlite3",
                seed_path=core_seed, api_url="http://127.0.0.1:9", log_cooldown=False,
            )
            self.assertFalse(res_core_noop["seed_synced"])

    def test_l1_only_missing_tol_and_breaker_ob_tz_aware_and_m1_resample_fallback(self) -> None:
        import pandas as pd
        import tuning_backfill as tb
        import tuning_build_dataset as tbd

        t0 = pd.Timestamp("2026-12-10 10:00:00+00:00")
        df_l1_only = pd.DataFrame([
            {
                "flow": "L1",
                "swing_left": 3,
                "entry_time": t0,
                f"exit_{tr.TAG}": t0 + pd.Timedelta(hours=1),
                f"out_{tr.TAG}": "WIN",
                f"r_{tr.TAG}": 1.6,
                "r_15": 1.5,
                "r_16": 1.6,
                "r_20": 2.0,
                "mfe_r": 1.8,
                "mae_r": 0.3,
                "session": "europe",
                "sl_bound": "structure",
                "zone_id": "ob_btc_1",
                "zone_kind": "order_block",
                "mss_ratio": 0.95,
                "sfp_flag": False,
                "latency_bars": 4,
                "side": "buy",
            }
        ])
        self.assertTrue(tr.l2_events(df_l1_only, 3, 0.12, 1.0, 1.2, symbol="BTCUSDc").empty)
        live_btc = {
            "_sl": 3,
            "_l2_sl": 3,
            "_tol": 0.12,
            "displacement_mult": 0.80,
            "max_penetration_atr": 1.00,
            "min_wick_body_ratio": 1.20,
            "buffer_atr_mult": 0.95,
        }
        diag_txt = tr.diagnostics_md(df_l1_only, {}, live_btc, df_l1_only, symbol="BTCUSDc")
        self.assertIn("Cấu trúc SL", diag_txt)

        m1_idx = pd.date_range("2026-12-01 00:00:00", periods=60, freq="1min", tz="UTC")
        m1_df = pd.DataFrame({
            "datetime": m1_idx,
            "open": np.linspace(100.0, 105.0, 60),
            "high": np.linspace(101.0, 106.0, 60),
            "low": np.linspace(99.0, 104.0, 60),
            "close": np.linspace(100.5, 105.5, 60),
            "volume": 10.0,
        })
        res_20m = tb._resample_fallback_frame(m1_df, "20min")
        self.assertIsNotNone(res_20m)
        self.assertEqual(len(res_20m), 3)

        cfgs = {c.flow_id: c for c in tc.load_specialized_flow_configs()}
        idx_9m = pd.date_range("2026-12-01", periods=1000, freq="9min", tz="UTC")
        t_arr = np.arange(len(idx_9m), dtype=float)
        zig = 45000.0 + 400.0 * np.sin(t_arr / 6.0) + 180.0 * np.sin(t_arr / 2.2) + 2.5 * t_arr
        dir_step = np.where((np.arange(len(idx_9m)) % 2) == 0, 35.0, -25.0)
        df_9m = pd.DataFrame({
            "datetime": idx_9m,
            "open": zig - dir_step,
            "high": zig + 95.0,
            "low": zig - 95.0,
            "close": zig + dir_step,
            "volume": 50.0,
        })
        df_20m = tb._resample_fallback_frame(df_9m, "20min")
        df_4h = tb._resample_fallback_frame(df_9m, "4h")
        assert df_20m is not None and df_4h is not None
        rows_b3 = tbd.replay_specialized_flow(cfgs["B3"], (df_9m, df_20m, df_4h), 2, [0.12], idx_9m[700])
        self.assertIsInstance(rows_b3, list)

    def test_backtest_liq_breakout_htf_bias_gate_causal_symmetric_fail_closed(self) -> None:
        import pandas as pd
        from unittest.mock import MagicMock, patch
        import backtest_live_parity as blp

        def _ohlc(start: str, freq: str, n: int) -> pd.DataFrame:
            idx = pd.date_range(start, periods=n, freq=freq, tz="UTC")
            base = np.linspace(3600.0, 3650.0, n)
            return pd.DataFrame({"datetime": idx, "open": base, "high": base + 3.0, "low": base - 3.0, "close": base + 1.0, "volume": 10.0})

        t_df = _ohlc("2026-12-01 05:00:00", "5min", 120)
        s_df = _ohlc("2026-11-30 00:00:00", "15min", 200)
        m_df = _ohlc("2026-11-28 00:00:00", "1h", 140)
        h4_full = _ohlc("2026-11-28 00:00:00", "4h", 40)
        t_cls = pd.to_datetime(t_df["datetime"], utc=True) + pd.Timedelta(minutes=5)
        bc_list = [pd.Timestamp("2026-12-01 09:00:00+00:00"), pd.Timestamp("2026-12-01 12:05:00+00:00"), pd.Timestamp("2026-12-01 12:10:00+00:00")]
        sides = ["buy", "buy", "sell"]
        i_list = [int(t_cls.searchsorted(bc)) for bc in bc_list]
        for i, bc in zip(i_list, bc_list):
            self.assertEqual(t_cls.iloc[i], bc)

        def _bar_info(*_a, **_k):
            out = {}
            for i, bc, sd in zip(i_list, bc_list, sides):
                c = 3640.0 if sd == "buy" else 3600.0
                px = c - 0.5 if sd == "buy" else c + 0.5
                out[i] = {
                    "bc": bc, "idx_s": 100, "idx_m": 60, "mb": sd, "sb": sd, "atr": 2.0,
                    "o": c - 3.0 if sd == "buy" else c + 3.0, "h": c + 0.2, "l": c - 3.2, "c": c, "prev_c": c - 3.0,
                    "body": 3.0, "rng": 3.4, "broken": [(px, sd, 3.5, "pdh", "Pool")],
                }
            return out

        bias_by_last_open = {
            pd.Timestamp("2026-12-01 04:00:00+00:00"): "buy",
            pd.Timestamp("2026-12-01 08:00:00+00:00"): "sell",
        }
        seen_last: list[tuple[pd.Timestamp, int]] = []

        def _fake_bias(frame, left=2, right=None):
            last_open = pd.Timestamp(frame["datetime"].iloc[-1])
            seen_last.append((last_open, len(frame)))
            return bias_by_last_open.get(last_open)

        calls: list[tuple[str, str]] = []

        def _fake_sl_tp(symbol, flow_id, side, *a, **k):
            calls.append((side, str(a[3]["datetime"].iloc[-1])))
            return None

        stream = MagicMock()
        stream.resolve_entry.side_effect = lambda side, bc, c: (c, int(bc.timestamp() * 1000), True)

        def _run(htf_tf, frames_extra):
            calls.clear()
            seen_last.clear()
            frames = {"5min": t_df, "15min": s_df, "1h": m_df, **frames_extra}
            with patch.object(blp, "_scan_broken_liq_pools_fast", side_effect=_bar_info), patch.object(
                blp, "determine_structure_bias", side_effect=_fake_bias
            ), patch.object(blp, "_compute_live_sl_tp", side_effect=_fake_sl_tp):
                res = blp.backtest_liq_breakout_flow(
                    "XAUUSDc", "X2", "5min", "15min", "1h", frames, stream, [], pd.Timestamp("2026-12-01 05:00:00+00:00"),
                    swing_left=2, disp_mult=0.5, min_body_ratio=0.5, min_pen=0.1, max_chase=0.8, eqh_tol=0.12,
                    min_pool_score=2.5, exclude_htf_swing=True, buf_mult=0.9, primary_rr=1.35, align_setup=True,
                    london_ny_only=False, htf_bias_tf=htf_tf, live_cent_mode=False,
                )
            return res, list(calls), list(seen_last)

        res_none, calls_none, seen_none = _run(None, {"4h": h4_full})
        self.assertEqual(res_none, [])
        self.assertEqual([c[0] for c in calls_none], ["buy", "buy", "sell"])
        self.assertEqual(seen_none, [])

        res_g, calls_g, seen_g = _run("4h", {"4h": h4_full})
        self.assertEqual([c[0] for c in calls_g], ["buy", "sell"])
        self.assertEqual([s[0] for s in seen_g], [pd.Timestamp("2026-12-01 04:00:00+00:00"), pd.Timestamp("2026-12-01 08:00:00+00:00")])
        for (last_open, n_bars), bc in zip(seen_g, [bc_list[0], bc_list[1]]):
            self.assertLessEqual(last_open + pd.Timedelta(hours=4), bc)
            self.assertLessEqual(n_bars, 80)

        res_m, calls_m, seen_m = _run("4h", {})
        self.assertEqual(res_m, [])
        self.assertEqual(calls_m, [])

        h4_short = h4_full[h4_full["datetime"] >= pd.Timestamp("2026-11-30 12:00:00+00:00")].reset_index(drop=True)
        _, calls_s, seen_s = _run("4h", {"4h": h4_short})
        self.assertEqual(calls_s, [])
        self.assertEqual(seen_s, [])

        bias_by_last_open[pd.Timestamp("2026-12-01 04:00:00+00:00")] = "sell"
        bias_by_last_open[pd.Timestamp("2026-12-01 08:00:00+00:00")] = "buy"
        _, calls_flip, _ = _run("4h", {"4h": h4_full})
        self.assertEqual([c[0] for c in calls_flip], ["buy"])

    def test_tuning_replay_liq_breakout_htf_bias_gate_matches_independent_bias(self) -> None:
        import bisect
        from dataclasses import replace
        import tempfile
        import pandas as pd
        from unittest.mock import patch
        import tuning_build_dataset as tbd
        from app.smc_strategy import determine_structure_bias

        dataset_tmp = tempfile.TemporaryDirectory()
        self.addCleanup(dataset_tmp.cleanup)
        original_dataset_dir = tbd.DATASET_DIR
        original_common_dataset_dir = tc.DATASET_DIR
        original_ohlcv_dir = tbd.OHLCV_DIR
        original_common_ohlcv_dir = tc.OHLCV_DIR
        tbd.DATASET_DIR = Path(dataset_tmp.name)
        tc.DATASET_DIR = Path(dataset_tmp.name)
        tbd.OHLCV_DIR = Path(dataset_tmp.name) / "ohlcv"
        tc.OHLCV_DIR = tbd.OHLCV_DIR
        self.addCleanup(setattr, tbd, "DATASET_DIR", original_dataset_dir)
        self.addCleanup(setattr, tc, "DATASET_DIR", original_common_dataset_dir)
        self.addCleanup(setattr, tbd, "OHLCV_DIR", original_ohlcv_dir)
        self.addCleanup(setattr, tc, "OHLCV_DIR", original_common_ohlcv_dir)

        cfgs = {c.flow_id: c for c in tc.load_specialized_flow_configs()}
        self.assertEqual(cfgs["X2"].htf_bias_tf, "2h")
        self.assertEqual(cfgs["O2"].htf_bias_tf, "4h")
        self.assertEqual(cfgs["G2"].htf_bias_tf, "4h")
        rng = np.random.default_rng(7)
        idx_t = pd.date_range("2026-11-01", periods=1600, freq="15min", tz="UTC")
        steps = rng.normal(0, 3.0, len(idx_t)) + 0.8 * np.sin(np.arange(len(idx_t)) / 150.0)
        close = 3500.0 + np.cumsum(steps)
        open_ = np.r_[close[0], close[:-1]]
        high = np.maximum(open_, close) + rng.uniform(0.5, 3.0, len(idx_t))
        low = np.minimum(open_, close) - rng.uniform(0.5, 3.0, len(idx_t))
        df_t = pd.DataFrame({"datetime": idx_t, "open": open_, "high": high, "low": low, "close": close, "volume": 100.0})
        agg = {"open": "first", "high": "max", "low": "min", "close": "last", "volume": "sum"}
        df_s = df_t.set_index("datetime").resample("1h").agg(agg).dropna().reset_index()
        df_m = df_t.set_index("datetime").resample("4h").agg(agg).dropna().reset_index()
        df_h = df_t.set_index("datetime").resample("12h").agg(agg).dropna().reset_index()
        base_cfg = replace(cfgs["X2"], trigger_tf="15min", setup_tf="1h", macro_tf="4h", london_ny_only=False)
        rows_none = tbd.replay_specialized_flow(replace(base_cfg, htf_bias_tf=None), (df_t, df_s, df_m), 2, [0.12], idx_t[300])
        self.assertGreater(len(rows_none), 0)
        self.assertEqual(
            tbd.replay_specialized_flow(replace(base_cfg, htf_bias_tf="12h"), (df_t, df_s, df_m), 2, [0.12], idx_t[300]),
            [],
        )
        rows_g = tbd.replay_specialized_flow(
            replace(base_cfg, htf_bias_tf="12h"), (df_t, df_s, df_m), 2, [0.12], idx_t[300], extra_htf={"12h": df_h}
        )
        h_cls = list(pd.to_datetime(df_h["datetime"], utc=True) + pd.Timedelta(hours=12))

        def _key(r):
            return (pd.Timestamp(r["entry_time"]), r["side"])

        expected = set()
        for r in rows_none:
            confirm_close = pd.Timestamp(r["entry_time"]) + pd.Timedelta(minutes=15)
            k = bisect.bisect_right(h_cls, confirm_close)
            if k < 12:
                continue
            b = determine_structure_bias(df_h.iloc[max(0, k - 80) : k].reset_index(drop=True), left=2)
            if b == r["side"]:
                expected.add(_key(r))
        got = {_key(r) for r in rows_g}
        self.assertTrue(got.issubset({_key(r) for r in rows_none}))
        self.assertLess(len(got), len({_key(r) for r in rows_none}))
        self.assertEqual(got, expected)

        import tuning_backfill as tb
        from app.config import Settings
        from app.ohlcv_store import ParquetOHLCVStore

        with tempfile.TemporaryDirectory() as td:
            td_p = Path(td)
            t_st = ParquetOHLCVStore(str(td_p / "tune"))
            l_st = ParquetOHLCVStore(str(td_p / "live"))
            df_5m = pd.DataFrame({
                "datetime": pd.date_range("2026-11-28", periods=400, freq="5min", tz="UTC"),
                "open": 70.0, "high": 70.4, "low": 69.6, "close": 70.1, "volume": 10.0,
            })
            df_15m = df_5m.set_index("datetime").resample("15min").agg(agg).dropna().reset_index()
            df_1h = df_5m.set_index("datetime").resample("1h").agg(agg).dropna().reset_index()
            for tf_k, df_k in (("5min", df_5m), ("15min", df_15m), ("1h", df_1h)):
                t_st.save_frame(tf_k, "XAUUSDC", df_k)
            orig_d = tbd.DATASET_DIR
            try:
                tbd.DATASET_DIR = td_p / "ds"
                tbd.DATASET_DIR.mkdir(parents=True, exist_ok=True)
                tbd.build_specialized_flow(cfgs["X2"], [2], [0.12], 5, True, t_st, l_st)
                meta_x2 = tc.read_json(tbd.flow_meta_path("X2"))
                self.assertIn("2h", meta_x2["signature"]["filters"])
            finally:
                tbd.DATASET_DIR = orig_d
            with patch(
                "app.config.get_settings",
                return_value=Settings(
                    _env_file=None,
                    paper_db_path=str(td_p / "paper.sqlite3"),
                ),
            ):
                bf_res = tb.backfill_symbol(None, t_st, "USOILc", 3, live_store=l_st)
            self.assertIn("4h", bf_res)

    def test_backfill_drops_unclosed_forming_bar_and_keeps_latest_duplicate(self) -> None:
        import tempfile
        from types import SimpleNamespace
        from unittest.mock import patch
        import pandas as pd
        import tuning_backfill as tb
        from app.ohlcv_store import ParquetOHLCVStore

        now_utc = pd.Timestamp.now(tz="UTC").floor("1h")
        closed_idx = pd.date_range(now_utc - pd.Timedelta(hours=10), periods=10, freq="1h", tz="UTC")
        forming_ts = now_utc
        df_old = pd.DataFrame({
            "datetime": closed_idx,
            "open": 161.0,
            "high": 161.1,
            "low": 160.9,
            "close": 161.0,
            "tick_count": 1,
        })
        df_live = pd.DataFrame({
            "datetime": list(closed_idx[-3:]) + [forming_ts],
            "open": 161.2,
            "high": 161.5,
            "low": 161.1,
            "close": 161.4,
            "tick_count": [1500, 1600, 1700, 3],
        })
        with tempfile.TemporaryDirectory() as td:
            t_store = ParquetOHLCVStore(f"{td}/tune")
            l_store = ParquetOHLCVStore(f"{td}/live")
            t_store.save_frame("1h", "USDJPYC", df_old)
            l_store.save_frame("1h", "USDJPYC", df_live)
            with (
                patch.object(tb, "load_live_params", return_value={"trigger_tf": "1h", "setup_tf": "1h", "macro_tf": "1h"}),
                patch.object(
                    tb,
                    "load_specialized_flow_configs",
                    return_value=[SimpleNamespace(enabled=True, trigger_tf="1h", setup_tf="1h", macro_tf="1h", poi_kind="ema_pullback")],
                ),
            ):
                tb.backfill_symbol(None, t_store, "USDJPYc", 5, live_store=l_store)
            saved = t_store.load_frame("1h", "USDJPYC")
            self.assertFalse(saved.empty)
            self.assertLess(pd.Timestamp(saved["datetime"].max()), forming_ts)
            self.assertAlmostEqual(float(saved.iloc[-1]["close"]), 161.4)
            self.assertEqual(int(saved.iloc[-1]["tick_count"]), 1700)

    def test_specialized_flow_signature_invalidates_on_max_mss_body_and_overshoot_change(self) -> None:
        from dataclasses import replace as _dc_replace
        import json
        import tempfile
        import pandas as pd
        import tuning_build_dataset as tbd
        import tuning_common as tc
        from app.ohlcv_store import ParquetOHLCVStore

        cfgs = {c.flow_id: c for c in tc.load_specialized_flow_configs()}
        idx_15 = pd.date_range("2026-11-15", periods=320, freq="15min", tz="UTC")
        wave = 50000.0 + 300.0 * np.sin(np.linspace(0, 12 * np.pi, len(idx_15)))
        df_15 = pd.DataFrame({
            "datetime": idx_15,
            "open": wave - 30.0,
            "high": wave + 90.0,
            "low": wave - 90.0,
            "close": wave + 30.0,
            "volume": 50.0,
        })
        df_1h = df_15.set_index("datetime").resample("1h").agg(
            {"open": "first", "high": "max", "low": "min", "close": "last", "volume": "sum"}
        ).dropna().reset_index()
        df_4h = df_15.set_index("datetime").resample("4h").agg(
            {"open": "first", "high": "max", "low": "min", "close": "last", "volume": "sum"}
        ).dropna().reset_index()

        with tempfile.TemporaryDirectory() as td:
            td_path = Path(td)
            t_store = ParquetOHLCVStore(str(td_path / "tune"))
            l_store = ParquetOHLCVStore(str(td_path / "live"))
            for tf, frame in (("15min", df_15), ("1h", df_1h), ("4h", df_4h)):
                t_store.save_frame(tf, "BTCUSDC", frame)

            orig_ds = tbd.DATASET_DIR
            orig_fm = tbd.flow_meta_path
            orig_fd = tbd.flow_dataset_path
            orig_ohlcv = tbd.OHLCV_DIR
            try:
                tbd.DATASET_DIR = td_path / "ds"
                tbd.OHLCV_DIR = td_path / "ohlcv"
                tbd.DATASET_DIR.mkdir(parents=True, exist_ok=True)
                tbd.flow_meta_path = lambda fid: tbd.DATASET_DIR / f"FLOW_{fid}_meta.json"
                tbd.flow_dataset_path = lambda fid: tbd.DATASET_DIR / f"FLOW_{fid}_signals.parquet"

                b2_old = _dc_replace(cfgs["B2"], trigger_tf="15min", setup_tf="1h", macro_tf="4h", max_mss_body_atr=1.80)
                tbd.build_specialized_flow(b2_old, [3], [0.12], 14, False, t_store, l_store)
                sig_old = json.loads(tbd.flow_meta_path("B2").read_text(encoding="utf-8"))["signature"]

                b2_new = _dc_replace(b2_old, max_mss_body_atr=1.60)
                tbd.build_specialized_flow(b2_new, [3], [0.12], 14, False, t_store, l_store)
                meta_new = json.loads(tbd.flow_meta_path("B2").read_text(encoding="utf-8"))
                self.assertNotEqual(sig_old, meta_new["signature"])
                self.assertEqual(meta_new["mode"], "full")
            finally:
                tbd.DATASET_DIR = orig_ds
                tbd.flow_meta_path = orig_fm
                tbd.flow_dataset_path = orig_fd
                tbd.OHLCV_DIR = orig_ohlcv

    def test_tuning_report_metrics_and_param_tables_include_rolling_sl_drift(self) -> None:
        import pandas as pd

        rows = []
        plan = [
            ("2026-12-01", "WIN", 1.6),
            ("2026-12-01", "WIN", 1.6),
            ("2026-12-02", "WIN", 1.6),
            ("2026-12-02", "LOSS", -1.0),
            ("2026-12-03", "WIN", 1.6),
            ("2026-12-04", "LOSS", -1.0),
            ("2026-12-05", "LOSS", -1.0),
            ("2026-12-05", "LOSS", -1.0),
            ("2026-12-06", "LOSS", -1.0),
            ("2026-12-06", "LOSS", -1.0),
        ]
        for idx, (d_str, oc, r_val) in enumerate(plan):
            ts = pd.Timestamp(f"{d_str}T{8 + (idx % 3):02d}:00:00Z")
            rows.append(
                {
                    "entry_time": ts,
                    "flow": "L1",
                    "side": "buy",
                    f"out_{tr.TAG}": oc,
                    f"r_{tr.TAG}": r_val,
                }
            )
        chosen = pd.DataFrame(rows)
        mid = pd.Timestamp("2026-12-04T00:00:00Z")
        holdout = pd.Timestamp("2026-12-05T00:00:00Z")
        m = tr.metrics(chosen, mid=mid, holdout_start=holdout)
        self.assertIn("sl_drift", m)
        self.assertEqual(m["sl_drift"]["drift_status"], "CREEPING_SL_ALERT")
        self.assertTrue(m["sl_drift"]["alert"])

        md_core = tr.param_table_md("displacement_mult", 0.90, {0.90: m})
        self.assertIn("SL Drift", md_core)
        self.assertIn("SL tăng dần", md_core)

        md_spec = tr.specialized_param_table_md("displacement_mult", 0.90, {0.90: m})
        self.assertIn("SL Drift", md_spec)
        self.assertIn("SL tăng dần", md_spec)

    def test_adaptive_sl_drift_blocks_creeping_candidate_and_triggers_early_decay_recovery(self) -> None:
        cfgs = {c.flow_id: c for c in tc.load_specialized_flow_configs()}
        b5_cfg = cfgs["B5"]

        stable_drift = {
            "alert": False,
            "drift_status": "STABLE",
            "prior_sl_pct": 35.0,
            "tail_sl_pct": 35.0,
            "daily_sl_slope_pct_per_day": 0.0,
        }
        creeping_drift = {
            "alert": True,
            "drift_status": "CREEPING_SL_ALERT",
            "prior_sl_pct": 30.0,
            "tail_sl_pct": 80.0,
            "daily_sl_slope_pct_per_day": 7.5,
        }
        cured_drift = {
            "alert": False,
            "drift_status": "STABLE",
            "prior_sl_pct": 30.0,
            "tail_sl_pct": 40.0,
            "daily_sl_slope_pct_per_day": 1.0,
        }

        k_base = {(f"2026-12-{d:02d} 08:00", "L1", "buy") for d in range(1, 16)}
        k_cand_3 = {(f"2026-12-{d:02d} 08:00", "L1", "buy") for d in range(1, 13)}
        k_cand_2 = {(f"2026-12-{d:02d} 08:00", "L1", "buy") for d in range(1, 14)}
        d_base = {"2026-12-01": 1.6, "2026-12-05": -1.0, "2026-12-08": -1.0}
        d_better = {"2026-12-01": 1.6, "2026-12-05": 0.0, "2026-12-08": 0.0}

        cur_stable = {
            "n": 15, "exp": 0.10, "sum_r": 1.50, "h1": 0.10, "h2": 0.10,
            "n_l1": 15, "exp_l1": 0.10, "n_l2": 0, "exp_l2": 0.0,
            "trade_keys": k_base, "daily_r": d_base,
            "train_n": 10, "train_exp": 0.10, "train_exp_l1": 0.10,
            "oos_n": 5, "oos_exp": 0.10, "oos_sum_r": 0.50,
            "sl_drift": stable_drift,
        }
        cand_creeping = {
            "n": 12, "exp": 0.28, "sum_r": 3.36, "h1": 0.45, "h2": 0.08,
            "n_l1": 12, "exp_l1": 0.28, "n_l2": 0, "exp_l2": 0.0,
            "trade_keys": k_cand_3, "daily_r": d_better,
            "train_n": 9, "train_exp": 0.35, "train_exp_l1": 0.35,
            "oos_n": 3, "oos_exp": 0.07, "oos_sum_r": 0.21,
            "sl_drift": creeping_drift,
        }
        tbl_block_core = {
            0.80: {**cand_creeping, "exp": 0.24, "exp_l1": 0.24},
            0.90: cur_stable,
            1.00: cand_creeping,
        }
        d_blk_core = tr.decide("BTCUSDc", "displacement_mult", 0.90, tbl_block_core, coverage_ok=True, cooldown_since=None)
        self.assertEqual(d_blk_core["decision"], "keep")
        self.assertTrue(any("không trượt SL cuối kỳ" in f for f in d_blk_core["failed"]))

        d_blk_spec = tr.decide_specialized_flow(
            b5_cfg, "max_penetration_atr", 0.90, tbl_block_core, coverage_ok=True, min_cov_days=17.1, cooldown_since=None
        )
        self.assertEqual(d_blk_spec["decision"], "keep")
        self.assertTrue(any("không trượt SL cuối kỳ" in f for f in d_blk_spec["failed"]))

        cur_obsolete = {
            "n": 15, "exp": 0.12, "sum_r": 1.80, "h1": 0.45, "h2": -0.25,
            "n_l1": 15, "exp_l1": 0.12, "n_l2": 0, "exp_l2": 0.0,
            "trade_keys": k_base, "daily_r": d_base,
            "train_n": 10, "train_exp": 0.32, "train_exp_l1": 0.32,
            "oos_n": 5, "oos_exp": -0.28, "oos_sum_r": -1.40,
            "sl_drift": creeping_drift,
        }
        cand_recovery = {
            "n": 13, "exp": 0.215, "sum_r": 2.80, "h1": 0.36, "h2": 0.05,
            "n_l1": 13, "exp_l1": 0.215, "n_l2": 0, "exp_l2": 0.0,
            "trade_keys": k_cand_2, "daily_r": d_better,
            "train_n": 10, "train_exp": 0.28, "train_exp_l1": 0.28,
            "oos_n": 3, "oos_exp": 0.00, "oos_sum_r": 0.00,
            "sl_drift": cured_drift,
        }
        tbl_rec = {
            0.70: cand_recovery,
            0.80: {**cand_recovery, "exp": 0.19, "exp_l1": 0.19, "sum_r": 2.47},
            0.90: cur_obsolete,
        }
        d_rec_spec = tr.decide_specialized_flow(
            b5_cfg, "max_penetration_atr", 0.90, tbl_rec, coverage_ok=True, min_cov_days=17.1, cooldown_since=None
        )
        self.assertEqual(d_rec_spec["decision"], "change")
        self.assertEqual(d_rec_spec["to"], 0.70)
        self.assertEqual(d_rec_spec["trigger_mode"], "decay_recovery")
        self.assertIn("KHẮC PHỤC SL TĂNG DẦN", d_rec_spec["reason"])

        d_rec_core = tr.decide("BTCUSDc", "displacement_mult", 0.90, tbl_rec, coverage_ok=True, cooldown_since=None)
        self.assertEqual(d_rec_core["decision"], "change")
        self.assertEqual(d_rec_core["to"], 0.70)
        self.assertEqual(d_rec_core["trigger_mode"], "decay_recovery")
        self.assertIn("KHẮC PHỤC SL TĂNG DẦN", d_rec_core["reason"])

        tbl_no_live_creep = {
            0.70: cand_recovery,
            0.80: {**cand_recovery, "exp": 0.19, "exp_l1": 0.19, "sum_r": 2.47},
            0.90: {**cur_obsolete, "sl_drift": stable_drift},
        }
        d_must_keep = tr.decide_specialized_flow(
            b5_cfg, "max_penetration_atr", 0.90, tbl_no_live_creep, coverage_ok=True, min_cov_days=17.1, cooldown_since=None
        )
        self.assertEqual(d_must_keep["decision"], "keep")


if __name__ == "__main__":
    unittest.main()

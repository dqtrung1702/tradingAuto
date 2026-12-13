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
        self.assertFalse(tc.is_forex_l2_only_symbol("USDJPYc"))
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
        self.assertAlmostEqual(sim_news["exit_px"], 3600.60, places=2)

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
            {"L8", "L9", "L10", "X2", "X3", "X4", "B3", "B4", "B6", "B7", "B8", "B9", "T1", "U1", "U2", "E2", "E3", "G2"},
        )
        # 3m/5m/9m flows -> 14d (min 9.0d), 15m flows -> 28d (min 17.1d)
        for fid_fast in ("L8", "X2", "X4", "B4", "B9", "T1", "U1", "U2"):
            w_d = tc.specialized_flow_window_days(cfgs[fid_fast].trigger_tf, 14)
            self.assertEqual(w_d, 14)
            self.assertEqual(tc.min_trading_days_for_window(w_d), 9.0)
        for fid_15m in ("L9", "L10", "X3", "B3", "B6", "B7", "B8", "E2", "E3", "G2"):
            w_d = tc.specialized_flow_window_days(cfgs[fid_15m].trigger_tf, 14)
            self.assertEqual(w_d, 28)
            self.assertEqual(tc.min_trading_days_for_window(w_d), 17.1)

        # XAU L8 (3min): giữ nguyên sàn/trần SL rộng [12..25] và TP gọn [15..32.5] ở biến động chuẩn, tự giãn +50% khi ATR_15m tăng 1.5x
        l8 = cfgs["L8"]
        spec_l8 = tc.flow_sl_tp_spec(
            l8, "buy", 3600.0, 3598.0, 3600.0, 3597.5, 3601.0, atr_value=3.0, hour_utc=8, is_sfp=True
        )
        self.assertIsNotNone(spec_l8)
        sl_d, bnd, tp_fl, tp_ce = spec_l8  # type: ignore[misc]
        self.assertEqual((sl_d, bnd, tp_fl, tp_ce), (12.0, "floor", 15.0, 32.5))
        spec_l8_high_vol = tc.flow_sl_tp_spec(
            l8, "buy", 5400.0, 5397.0, 5400.0, 5396.5, 5401.0,
            atr_value=4.5, hour_utc=8, is_sfp=True, regime_atr_15m=8.90 * 1.5,
        )
        self.assertIsNotNone(spec_l8_high_vol)
        self.assertEqual(spec_l8_high_vol, (18.0, "floor", 22.5, 48.75))
        # Nếu SL cấu trúc > max_sl_chase_atr (5.5 * 3.0 = 16.5) -> từ chối
        spec_chase = tc.flow_sl_tp_spec(
            l8, "buy", 3600.0, 3580.0, 3600.0, 3580.0, 3601.0, atr_value=3.0, hour_utc=8, is_sfp=True
        )
        self.assertIsNone(spec_chase)

        # Kiểm định decide_specialized_flow (7 cổng + Holdout OOS 30%) & hạn ngạch 1 tham số/luồng
        base_days = {f"2026-12-0{d}": 0.1 for d in range(1, 6)}
        better_days = {f"2026-12-0{d}": 0.5 for d in range(1, 6)}
        k_base = {(f"2026-12-0{i} 01:00", "L8", "buy") for i in range(1, 6)}
        k_cand = k_base | {(f"2026-12-0{i} 03:00", "L8", "sell") for i in range(1, 5)}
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
        d_l8 = tr.decide_specialized_flow(
            l8, "max_penetration_atr", 0.85, tbl, coverage_ok=True, min_cov_days=9.0, cooldown_since=None
        )
        self.assertEqual(d_l8["decision"], "change")
        self.assertEqual(d_l8["to"], 0.75)
        self.assertEqual(d_l8["cli"], "--flow L8 --max-penetration 0.75")

        decs_multi = {
            "max_penetration_atr": dict(d_l8),
            "min_wick_body_ratio": {
                **d_l8, "param": "min_wick_body_ratio", "delta_exp_r": 0.16, "cli": "--flow L8 --min-wick-ratio 1.4",
            },
        }
        tr.select_single_flow_change(decs_multi, "L8")
        self.assertEqual(decs_multi["max_penetration_atr"]["decision"], "change")
        self.assertEqual(decs_multi["min_wick_body_ratio"]["decision"], "deferred")

        # Kiểm định update_specialized_flow_params + phân lập Cooldown SYMBOL:FLOW vs SYMBOL lõi
        with tempfile.TemporaryDirectory() as tmp:
            tmp_dir = Path(tmp)
            cfg_json = tmp_dir / "exp_flows.json"
            chg_jsonl = tmp_dir / "param_changes.jsonl"
            res_upd = usp.update_specialized_flow_params(
                flow_id="L8",
                symbol="XAUUSDc",
                max_penetration_atr=0.75,
                config_path=cfg_json,
                changes_path=chg_jsonl,
                api_url="http://127.0.0.1:9",  # offline port -> fallback atomic JSON
            )
            self.assertEqual(res_upd["flow"], "L8")
            self.assertEqual(res_upd["new"]["max_penetration_atr"], 0.75)
            saved_json = json.loads(cfg_json.read_text(encoding="utf-8"))
            self.assertEqual(saved_json["L8"]["max_penetration_atr"], 0.75)

            orig_changes_path = tr.PARAM_CHANGES_PATH
            try:
                tr.PARAM_CHANGES_PATH = chg_jsonl
                cds = tr.active_cooldowns(datetime.now(timezone.utc))
            finally:
                tr.PARAM_CHANGES_PATH = orig_changes_path
            self.assertIn(("XAUUSDC:L8", "max_penetration_atr"), cds)
            self.assertNotIn(("XAUUSDC", "max_penetration_atr"), cds)

            # Kiểm định update_specialized_flow_params ghi thẳng vào SQLite SSOT khi config_path=None
            from app.experimental_flows import load_all_flow_overrides

            ssot_db = tmp_dir / "ssot_tuning.sqlite3"
            res_db = usp.update_specialized_flow_params(
                flow_id="B7",
                symbol="BTCUSDc",
                displacement_mult=0.65,
                db_path=ssot_db,
                changes_path=tmp_dir / "pc_db.jsonl",
                api_url="http://127.0.0.1:9",
            )
            self.assertEqual(res_db["flow"], "B7")
            self.assertEqual(load_all_flow_overrides(ssot_db)["B7"]["displacement_mult"], 0.65)

        # Kiểm định replay_specialized_flow import & chạy sạch trên chuỗi OHLCV tổng hợp cho cả 5 họ poi_kind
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
        for sample_fid in ("B4", "L8", "L9", "L10", "X2", "X3", "B6", "B7", "B8", "B9"):
            rows_rep = tbd.replay_specialized_flow(
                cfgs[sample_fid], (df_t, df_s, df_m), cfgs[sample_fid].swing_left, [0.12], emit_cut
            )
            self.assertIsInstance(rows_rep, list)


if __name__ == "__main__":
    unittest.main()

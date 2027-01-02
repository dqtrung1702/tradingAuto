from __future__ import annotations

import contextlib
from decimal import Decimal
import importlib.util
import io
import json
from pathlib import Path
import re
import tempfile
import unittest
from unittest.mock import patch

import pandas as pd

from app.ohlcv_store import ParquetOHLCVStore
from app.paper_store import PaperStore
from scripts import monthly_strategy_audit as msa
from tools import quant_tournament_harness as qth
from tools.agent_hooks import scan_python_no_comments_or_docstrings
from tools.radartrading_ops import compute_anti_hunt_forensics, inspect_trade_xray
from tools.radartrading_ops.diagnostics import ANTI_HUNT_FLAG_WEIGHTS, _slice_closed_bars_no_lookahead

REPO_ROOT = Path(__file__).resolve().parents[1]
AUTOPSY_PATH = REPO_ROOT / ".agents" / "skills" / "quant-entry-optimizer" / "scripts" / "entry_autopsy.py"


def _load_autopsy_module():
    spec = importlib.util.spec_from_file_location("entry_autopsy_anti_hunt", str(AUTOPSY_PATH))
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def _mirror_frame(df: pd.DataFrame, pivot: float = 2500.0) -> pd.DataFrame:
    out = df.copy()
    orig_high = df["high"].astype(float)
    orig_low = df["low"].astype(float)
    out["open"] = 2.0 * pivot - df["open"].astype(float)
    out["close"] = 2.0 * pivot - df["close"].astype(float)
    out["high"] = 2.0 * pivot - orig_low
    out["low"] = 2.0 * pivot - orig_high
    return out


def _build_exposed_bait_buy_scenario() -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame, pd.Timestamp, float, float]:
    setup_start = pd.Timestamp("2026-11-01T00:00:00Z")
    setup_rows: list[dict[str, object]] = []
    for idx in range(30):
        ts = setup_start + pd.Timedelta(hours=idx)
        base = 2504.0 + (idx % 4) * 1.0
        o, h, l, c = base, base + 2.0, base - 1.5, base + 0.5
        if idx == 10:
            o, h, l, c = 2508.5, 2509.0, 2498.0, 2499.0
        elif idx == 11:
            o, h, l, c = 2499.0, 2512.0, 2498.5, 2511.0
        elif idx == 12:
            o, h, l, c = 2511.0, 2520.0, 2510.0, 2518.5
        elif idx >= 13:
            drift = 2512.0 + ((idx - 13) % 3) * 1.2
            o, h, l, c = drift, drift + 2.5, drift - 1.5, drift + 0.8
        setup_rows.append({"datetime": ts, "open": o, "high": h, "low": l, "close": c, "volume": 100.0})
    setup_df = pd.DataFrame(setup_rows)

    macro_start = pd.Timestamp("2026-10-28T00:00:00Z")
    macro_rows = [
        {
            "datetime": macro_start + pd.Timedelta(hours=4 * k),
            "open": 2495.0 + k * 0.8,
            "high": 2502.0 + k * 0.8,
            "low": 2490.0 + k * 0.8,
            "close": 2498.0 + k * 0.8,
            "volume": 400.0,
        }
        for k in range(20)
    ]
    macro_df = pd.DataFrame(macro_rows)

    entry_utc = setup_start + pd.Timedelta(hours=30)
    trig_count = 60
    trig_start = entry_utc - pd.Timedelta(minutes=5 * trig_count)
    trig_rows: list[dict[str, object]] = []
    for k in range(trig_count):
        ts = trig_start + pd.Timedelta(minutes=5 * k)
        base = 2506.0 + (k % 4) * 0.25
        o, h, l, c = base, base + 0.9, base - 0.5, base + 0.2
        if k == 15:
            o, h, l, c = 2505.8, 2506.5, 2501.5, 2506.0
        elif k == 28:
            o, h, l, c = 2505.9, 2506.6, 2501.52, 2506.1
        elif k >= 52:
            ramp = 2506.2 + (k - 52) * 1.0
            low_v = 2505.6 if k == 54 else ramp - 0.35
            o, h, l, c = ramp, ramp + 1.3, low_v, ramp + 0.95
        trig_rows.append({"datetime": ts, "open": o, "high": h, "low": l, "close": c, "volume": 50.0})
    trig_df = pd.DataFrame(trig_rows)

    entry_px = 2514.0
    sl_px = 2507.0
    return trig_df, setup_df, macro_df, entry_utc, entry_px, sl_px


def _build_stealth_post_sweep_buy_scenario() -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame, pd.Timestamp, float, float]:
    setup_start = pd.Timestamp("2026-11-01T00:00:00Z")
    setup_rows: list[dict[str, object]] = []
    for idx in range(30):
        ts = setup_start + pd.Timedelta(hours=idx)
        if idx < 15:
            top = 2520.0 + (idx % 3) * 2.0
            o, h, l, c = top, top + 4.0, top - 2.0, top + 1.0
        else:
            pull = 2515.0 - (idx - 15) * 1.4
            o, h, l, c = pull + 1.0, pull + 2.0, pull - 1.5, pull - 0.5
        setup_rows.append({"datetime": ts, "open": o, "high": h, "low": l, "close": c, "volume": 100.0})
    setup_df = pd.DataFrame(setup_rows)

    macro_start = pd.Timestamp("2026-10-28T00:00:00Z")
    macro_df = pd.DataFrame(
        [
            {
                "datetime": macro_start + pd.Timedelta(hours=4 * k),
                "open": 2505.0,
                "high": 2530.0,
                "low": 2500.0,
                "close": 2515.0,
                "volume": 300.0,
            }
            for k in range(20)
        ]
    )

    entry_utc = setup_start + pd.Timedelta(hours=30)
    trig_count = 60
    trig_start = entry_utc - pd.Timedelta(minutes=5 * trig_count)
    trig_rows: list[dict[str, object]] = []
    for k in range(trig_count):
        ts = trig_start + pd.Timedelta(minutes=5 * k)
        base = 2498.0 + (k % 4) * 0.5
        o, h, l, c = base, base + 1.0, base - 0.8, base + 0.2
        if k == 20:
            o, h, l, c = 2496.5, 2497.5, 2494.0, 2496.8
        elif k == 35:
            o, h, l, c = 2496.6, 2497.4, 2494.05, 2496.9
        elif k == 56:
            o, h, l, c = 2495.5, 2496.2, 2491.8, 2495.2
        elif k == 59:
            o, h, l, c = 2495.2, 2497.0, 2494.8, 2496.5
        trig_rows.append({"datetime": ts, "open": o, "high": h, "low": l, "close": c, "volume": 60.0})
    trig_df = pd.DataFrame(trig_rows)

    entry_px = 2496.5
    sl_px = 2490.2
    return trig_df, setup_df, macro_df, entry_utc, entry_px, sl_px


class AntiHuntForensicsDeepMineTests(unittest.TestCase):
    def test_exposed_bait_vs_stealth_entry_all_five_vulnerabilities(self) -> None:
        trig_b, setup_b, macro_b, entry_utc_b, entry_b, sl_b = _build_exposed_bait_buy_scenario()
        bait = compute_anti_hunt_forensics(
            causal_trig=trig_b,
            causal_setup=setup_b,
            causal_macro=macro_b,
            setup_tf="1h",
            macro_tf="4h",
            entry_utc=entry_utc_b,
            trade_side="buy",
            entry=entry_b,
            sl=sl_b,
            swing_left=2,
        )
        self.assertEqual(bait["exposure_tier"], "EXPOSED_BAIT")
        self.assertEqual(bait["exposure_score"], 100)
        for expected_flag in ANTI_HUNT_FLAG_WEIGHTS:
            self.assertIn(expected_flag, bait["vulnerability_flags"])
        self.assertTrue(bait["mid_air_clamped_sl"])
        self.assertFalse(bait["prior_sweep_reclaim_detected"])
        self.assertGreater(len(bait["unswept_magnets"]), 0)
        self.assertGreater(len(bait["poi_belly_traps"]), 0)
        self.assertGreater(float(bait["dealing_range_position_pct"]), 0.58)
        self.assertEqual(len(bait["stealth_remediation_hints"]), 5)
        self.assertTrue(any("BE +1.2R" in h for h in bait["stealth_remediation_hints"]))

        trig_s, setup_s, macro_s, entry_utc_s, entry_s, sl_s = _build_stealth_post_sweep_buy_scenario()
        stealth = compute_anti_hunt_forensics(
            causal_trig=trig_s,
            causal_setup=setup_s,
            causal_macro=macro_s,
            setup_tf="1h",
            macro_tf="4h",
            entry_utc=entry_utc_s,
            trade_side="buy",
            entry=entry_s,
            sl=sl_s,
            swing_left=2,
        )
        self.assertEqual(stealth["exposure_tier"], "STEALTH")
        self.assertEqual(stealth["exposure_score"], 0)
        self.assertEqual(stealth["vulnerability_flags"], [])
        self.assertEqual(stealth["unswept_magnets"], [])
        self.assertFalse(stealth["mid_air_clamped_sl"])
        self.assertTrue(stealth["prior_sweep_reclaim_detected"])
        self.assertLess(float(stealth["dealing_range_position_pct"]), 0.42)
        self.assertEqual(stealth["stealth_remediation_hints"], [])

    def test_buy_sell_mirror_symmetry_exact_1_to_1(self) -> None:
        pivot = 2500.0
        for builder in (_build_exposed_bait_buy_scenario, _build_stealth_post_sweep_buy_scenario):
            trig_buy, setup_buy, macro_buy, entry_utc, entry_buy, sl_buy = builder()
            buy_res = compute_anti_hunt_forensics(
                causal_trig=trig_buy,
                causal_setup=setup_buy,
                causal_macro=macro_buy,
                setup_tf="1h",
                macro_tf="4h",
                entry_utc=entry_utc,
                trade_side="buy",
                entry=entry_buy,
                sl=sl_buy,
                swing_left=2,
            )
            sell_res = compute_anti_hunt_forensics(
                causal_trig=_mirror_frame(trig_buy, pivot),
                causal_setup=_mirror_frame(setup_buy, pivot),
                causal_macro=_mirror_frame(macro_buy, pivot),
                setup_tf="1h",
                macro_tf="4h",
                entry_utc=entry_utc,
                trade_side="sell",
                entry=2.0 * pivot - entry_buy,
                sl=2.0 * pivot - sl_buy,
                swing_left=2,
            )
            self.assertEqual(buy_res["exposure_score"], sell_res["exposure_score"])
            self.assertEqual(buy_res["exposure_tier"], sell_res["exposure_tier"])
            self.assertEqual(buy_res["vulnerability_flags"], sell_res["vulnerability_flags"])
            self.assertEqual(buy_res["mid_air_clamped_sl"], sell_res["mid_air_clamped_sl"])
            self.assertEqual(buy_res["prior_sweep_reclaim_detected"], sell_res["prior_sweep_reclaim_detected"])
            self.assertEqual(len(buy_res["unswept_magnets"]), len(sell_res["unswept_magnets"]))
            self.assertEqual(len(buy_res["poi_belly_traps"]), len(sell_res["poi_belly_traps"]))
            self.assertAlmostEqual(
                float(buy_res["dealing_range_position_pct"]) + float(sell_res["dealing_range_position_pct"]),
                1.0,
                places=3,
            )

    def test_zero_lookahead_ignores_future_bars_pools_and_obs(self) -> None:
        trig_s, setup_s, macro_s, entry_utc, entry_s, sl_s = _build_stealth_post_sweep_buy_scenario()
        clean_res = compute_anti_hunt_forensics(
            causal_trig=_slice_closed_bars_no_lookahead(trig_s, "5min", entry_utc),
            causal_setup=_slice_closed_bars_no_lookahead(setup_s, "1h", entry_utc),
            causal_macro=_slice_closed_bars_no_lookahead(macro_s, "4h", entry_utc),
            setup_tf="1h",
            macro_tf="4h",
            entry_utc=entry_utc,
            trade_side="buy",
            entry=entry_s,
            sl=sl_s,
            swing_left=2,
        )

        future_trig = pd.concat(
            [
                trig_s,
                pd.DataFrame(
                    [
                        {
                            "datetime": entry_utc + pd.Timedelta(minutes=5 * k),
                            "open": 2491.0,
                            "high": 2550.0,
                            "low": 2480.0,
                            "close": 2490.5,
                            "volume": 999.0,
                        }
                        for k in range(10)
                    ]
                ),
            ],
            ignore_index=True,
        )
        future_setup = pd.concat(
            [
                setup_s,
                pd.DataFrame(
                    [
                        {
                            "datetime": entry_utc + pd.Timedelta(hours=k),
                            "open": 2495.0,
                            "high": 2496.0,
                            "low": 2485.0,
                            "close": 2486.0 if k == 0 else 2540.0,
                            "volume": 999.0,
                        }
                        for k in range(5)
                    ]
                ),
            ],
            ignore_index=True,
        )

        contaminated_res = compute_anti_hunt_forensics(
            causal_trig=_slice_closed_bars_no_lookahead(future_trig, "5min", entry_utc),
            causal_setup=_slice_closed_bars_no_lookahead(future_setup, "1h", entry_utc),
            causal_macro=_slice_closed_bars_no_lookahead(macro_s, "4h", entry_utc),
            setup_tf="1h",
            macro_tf="4h",
            entry_utc=entry_utc,
            trade_side="buy",
            entry=entry_s,
            sl=sl_s,
            swing_left=2,
        )
        self.assertEqual(clean_res, contaminated_res)

    def test_boundary_and_fail_closed_invalid_inputs(self) -> None:
        trig_s, setup_s, macro_s, entry_utc, entry_s, sl_s = _build_stealth_post_sweep_buy_scenario()
        for bad_kwargs in (
            {"causal_trig": pd.DataFrame(), "trade_side": "buy", "entry": 2500.0, "sl": 2490.0},
            {"causal_trig": trig_s, "trade_side": "flat", "entry": 2500.0, "sl": 2490.0},
            {"causal_trig": trig_s, "trade_side": "buy", "entry": 2500.0, "sl": 2500.0},
            {"causal_trig": trig_s, "trade_side": "buy", "entry": 2500.0, "sl": 2505.0},
            {"causal_trig": trig_s, "trade_side": "sell", "entry": 2500.0, "sl": 2495.0},
            {"causal_trig": trig_s, "trade_side": "buy", "entry": float("nan"), "sl": 2490.0},
            {"causal_trig": trig_s, "trade_side": "buy", "entry": 2500.0, "sl": float("inf")},
        ):
            res = compute_anti_hunt_forensics(
                causal_trig=bad_kwargs["causal_trig"],
                causal_setup=setup_s,
                causal_macro=macro_s,
                entry_utc=entry_utc,
                trade_side=bad_kwargs["trade_side"],
                entry=bad_kwargs["entry"],
                sl=bad_kwargs["sl"],
            )
            self.assertEqual(res["exposure_tier"], "INSUFFICIENT_DATA")
            self.assertEqual(res["exposure_score"], 0)
            self.assertEqual(res["vulnerability_flags"], [])

        dr_hi = float(setup_s.tail(24)["high"].max())
        dr_lo = float(setup_s.tail(24)["low"].min())
        exact_58 = dr_lo + 0.58 * (dr_hi - dr_lo)
        above_58 = dr_lo + 0.585 * (dr_hi - dr_lo)
        at_bound = compute_anti_hunt_forensics(
            causal_trig=trig_s,
            causal_setup=setup_s,
            causal_macro=macro_s,
            entry_utc=entry_utc,
            trade_side="buy",
            entry=exact_58,
            sl=sl_s,
        )
        over_bound = compute_anti_hunt_forensics(
            causal_trig=trig_s,
            causal_setup=setup_s,
            causal_macro=macro_s,
            entry_utc=entry_utc,
            trade_side="buy",
            entry=above_58,
            sl=sl_s,
        )
        self.assertNotIn("UNFAVORABLE_DEALING_RANGE_CHASE", at_bound["vulnerability_flags"])
        self.assertIn("UNFAVORABLE_DEALING_RANGE_CHASE", over_bound["vulnerability_flags"])

    def test_inspect_trade_xray_and_entry_autopsy_end_to_end_isolated(self) -> None:
        autopsy_mod = _load_autopsy_module()
        trig_b, setup_b, macro_b, entry_utc_b, entry_b, sl_b = _build_exposed_bait_buy_scenario()

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            ohlcv_store = ParquetOHLCVStore(str(root / "data" / "ohlcv"))
            ohlcv_store.save_frame("5min", "XAUUSDc", trig_b)
            ohlcv_store.save_frame("1h", "XAUUSDc", setup_b)
            ohlcv_store.save_frame("4h", "XAUUSDc", macro_b)

            ticks_dir = root / "data" / "parquet_ticks" / "XAUUSDc"
            ticks_dir.mkdir(parents=True, exist_ok=True)
            en_ms = int(entry_utc_b.timestamp() * 1000)
            ex_ms = en_ms + 900_000
            pd.DataFrame(
                [
                    {"time_msc": en_ms + 1000, "bid": entry_b + 1.0, "ask": entry_b + 1.2},
                    {"time_msc": ex_ms, "bid": sl_b, "ask": sl_b + 0.2},
                    {"time_msc": ex_ms + 60_000, "bid": sl_b - 2.0, "ask": sl_b - 1.8},
                    {"time_msc": ex_ms + 300_000, "bid": entry_b + 25.0, "ask": entry_b + 25.2},
                ]
            ).to_parquet(ticks_dir / "20261102.parquet", index=False)

            manifest_p = root / "manifest.json"
            trades = [
                {
                    "symbol": "XAUUSDc",
                    "flow_id": "X1",
                    "side": "buy",
                    "entry_utc": entry_utc_b.isoformat(),
                    "exit_utc": (entry_utc_b + pd.Timedelta(minutes=15)).isoformat(),
                    "entry": entry_b,
                    "sl": sl_b,
                    "final_sl": sl_b,
                    "tp": entry_b + 28.0,
                    "final_tp": entry_b + 28.0,
                    "exit_px": sl_b,
                    "risk": abs(entry_b - sl_b),
                    "volume": 0.1,
                    "outcome": "SL",
                    "r_mult": -1.0,
                    "tick_exact": True,
                    "note": "order_block",
                    "lifecycle_note": "direct_sl",
                }
            ]
            manifest_p.write_text(
                json.dumps({"start_utc": "2026-11-01T00:00:00+00:00", "trades": trades}),
                encoding="utf-8",
            )

            xray = inspect_trade_xray(manifest_p, flow_id="X1", outcome_filter="SL", limit=5, root_dir=root)
            self.assertEqual(xray["count"], 1)
            t0 = xray["trades"][0]
            self.assertEqual(t0["sl_pathology"], "STOP_HUNT_INDUCEMENT")
            self.assertIn("anti_hunt_forensics", t0)
            self.assertEqual(t0["anti_hunt_forensics"]["exposure_tier"], "EXPOSED_BAIT")
            self.assertEqual(t0["anti_hunt_forensics"]["exposure_score"], 100)

            from scripts.backtest_live_parity import SymbolPriceStream

            fake_frames = {"5min": trig_b, "1h": setup_b, "4h": macro_b}
            fake_stream = SymbolPriceStream("XAUUSDc", fake_frames, pd.Timestamp("2026-11-01T00:00:00Z"), root / "data" / "parquet_ticks")
            fake_stream._autopsy_frames = fake_frames
            out_json = root / "autopsy_out.json"
            buf = io.StringIO()
            with patch.object(autopsy_mod, "_load_symbol_streams", return_value={"XAUUSDc": fake_stream}), patch(
                "sys.argv",
                ["entry_autopsy.py", "--manifest", str(manifest_p), "--flows", "X1", "--out-json", str(out_json)],
            ), contextlib.redirect_stdout(buf):
                rc = autopsy_mod.main()
            self.assertEqual(rc, 0)
            self.assertIn("CONTRARIAN ANTI-HUNT EXPOSURE & SL MAGNET FORENSICS", buf.getvalue())
            saved = json.loads(out_json.read_text(encoding="utf-8"))
            self.assertEqual(saved["anti_hunt"]["diagnosed_n"], 1)
            self.assertEqual(saved["anti_hunt"]["tier_counts"]["EXPOSED_BAIT"], 1)
            self.assertEqual(saved["anti_hunt"]["by_flow"]["X1"]["exposed_bait_pct"], 100.0)

    def test_tournament_scout_prioritizes_combined_hunt_and_deep_early_exposure(self) -> None:
        grad_entry = {
            "n": 20,
            "net_r": 2.0,
            "pf": 1.35,
            "max_dd_r": 2.5,
            "recommendation": "KEEP_PAPER",
            "sl_drift": {"alert": False, "drift_status": "STABLE"},
        }
        split_hunt_stats = {
            "sl_count": 8,
            "diagnosed_sl_count": 8,
            "pathology_counts": {
                "STOP_HUNT_INDUCEMENT": 2,
                "DEEP_EARLY_ENTRY": 2,
                "GIVEBACK_OPPOSING_BARRIER": 2,
                "WRONG_BIAS_OR_CHASE": 2,
            },
            "pathology_shares": {
                "STOP_HUNT_INDUCEMENT": 0.25,
                "DEEP_EARLY_ENTRY": 0.25,
                "GIVEBACK_OPPOSING_BARRIER": 0.25,
                "WRONG_BIAS_OR_CHASE": 0.25,
            },
            "dominant_sl_pathology": "DEEP_EARLY_ENTRY",
            "dominant_sl_share": 0.25,
            "hunt_and_deep_count": 4,
            "hunt_and_deep_share": 0.50,
        }
        score_split, reasons_split = qth._score_flow_optimization_priority(
            grad_entry,
            split_hunt_stats,
            None,
            min_pf=1.30,
            max_dd_limit_r=6.5,
        )
        self.assertGreater(score_split, 0.0)
        self.assertTrue(any("anti_hunt_exposure=STOP_HUNT+DEEP_EARLY" in r for r in reasons_split))

        single_dom_hunt_stats = {
            **split_hunt_stats,
            "dominant_sl_pathology": "STOP_HUNT_INDUCEMENT",
            "dominant_sl_share": 0.50,
        }
        _, reasons_single = qth._score_flow_optimization_priority(
            grad_entry,
            single_dom_hunt_stats,
            None,
            min_pf=1.30,
            max_dd_limit_r=6.5,
        )
        self.assertTrue(any("dominant_sl_pathology=STOP_HUNT_INDUCEMENT" in r for r in reasons_single))
        self.assertFalse(any("anti_hunt_exposure=STOP_HUNT+DEEP_EARLY" in r for r in reasons_single))

    def test_monthly_audit_flags_sl_cap_mid_air_exposure_even_with_tf_override(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            data_dir = root / "data"
            tune_dir = data_dir / "tuning"
            ds_dir = tune_dir / "datasets"
            ds_dir.mkdir(parents=True, exist_ok=True)
            db_path = data_dir / "paper_trading.sqlite3"
            store = PaperStore(db_path)
            store.initialize(initial_balance=Decimal("4000"), leverage=500)

            ohlcv_store = ParquetOHLCVStore(str(data_dir / "ohlcv"))
            bars_15m = pd.DataFrame(
                [
                    {
                        "datetime": pd.Timestamp("2026-12-10T00:00:00Z") + pd.Timedelta(minutes=15 * i),
                        "open": 2650.0,
                        "high": 2656.0,
                        "low": 2644.0,
                        "close": 2651.0,
                        "volume": 100.0,
                    }
                    for i in range(60)
                ]
            )
            ohlcv_store.save_frame("15min", "XAUUSDc", bars_15m)

            pd.DataFrame({"sl_bound": ["cap"] * 5 + ["structure"] * 5}).to_parquet(
                ds_dir / "XAUUSDc_signals.parquet",
                index=False,
            )

            _, summary_high_cap = msa.generate_audit_report(days=30, root_dir=root)
            self.assertTrue(any("SL_CAP_MID_AIR_EXPOSURE — XAUUSDc" in fl for fl in summary_high_cap["flags"]))

            pd.DataFrame({"sl_bound": ["cap"] * 2 + ["structure"] * 8}).to_parquet(
                ds_dir / "XAUUSDc_signals.parquet",
                index=False,
            )
            _, summary_low_cap = msa.generate_audit_report(days=30, root_dir=root)
            self.assertFalse(any("SL_CAP_MID_AIR_EXPOSURE — XAUUSDc" in fl for fl in summary_low_cap["flags"]))

    def test_all_prompts_and_playbooks_enforce_contrarian_anti_hunt_and_valid_json_contracts(self) -> None:
        sig_md = (REPO_ROOT / "prompts" / "AI_Signal_Review.md").read_text(encoding="utf-8")
        cls_md = (REPO_ROOT / "prompts" / "AI_Position_Close_Review.md").read_text(encoding="utf-8")
        day_md = (REPO_ROOT / "prompts" / "daily_ops_and_tuning.md").read_text(encoding="utf-8")
        mon_md = (REPO_ROOT / "prompts" / "monthly_strategy_audit.md").read_text(encoding="utf-8")
        skl_md = (REPO_ROOT / ".agents" / "skills" / "quant-entry-optimizer" / "SKILL.md").read_text(encoding="utf-8")
        plb_md = (
            REPO_ROOT / ".agents" / "skills" / "quant-entry-optimizer" / "references" / "smc_entry_playbook.md"
        ).read_text(encoding="utf-8")

        self.assertIn("Contrarian Anti-Hunt Protocol", sig_md)
        self.assertIn("Depleted-Pool SL", sig_md)
        self.assertIn("OTE 62%–79%", sig_md)
        self.assertIn("Exposed SL Magnet", cls_md)
        self.assertIn("Double-Sweep", cls_md)
        self.assertIn("Contrarian Anti-Hunt Veto", day_md)
        self.assertIn("SL_CAP_MID_AIR_EXPOSURE", mon_md)
        self.assertIn("Stealth Entry > Passive SL Widening", mon_md)
        self.assertIn("anti_hunt_forensics", skl_md)
        self.assertIn("UNSWEPT_LIQUIDITY_MAGNET_AT_SL", plb_md)

        sig_blocks = re.findall(r"```json\s*(\{.*?\})\s*```", sig_md, flags=re.DOTALL)
        self.assertGreaterEqual(len(sig_blocks), 2)
        sig_out = json.loads(sig_blocks[1])
        scores = sig_out["scores"]
        expected_total = sum(int(grp["subtotal"]) for grp in scores.values())
        self.assertEqual(sig_out["total_score"], expected_total)
        for grp in scores.values():
            comp_sum = sum(int(v) for k, v in grp.items() if k != "subtotal")
            self.assertEqual(int(grp["subtotal"]), comp_sum)

        cls_blocks = re.findall(r"```json\s*(\{.*?\})\s*```", cls_md, flags=re.DOTALL)
        self.assertGreaterEqual(len(cls_blocks), 2)
        cls_out = json.loads(cls_blocks[1])
        self.assertEqual(cls_out["close_confidence_score"], sum(int(v) for v in cls_out["scores"].values()))

    def test_modified_python_modules_have_zero_comments_and_zero_docstrings(self) -> None:
        targets = [
            REPO_ROOT / "tools" / "radartrading_ops" / "diagnostics.py",
            REPO_ROOT / "tools" / "radartrading_ops" / "__init__.py",
            REPO_ROOT / "tools" / "quant_tournament_harness.py",
            REPO_ROOT / "tools" / "radartrading_mcp.py",
            REPO_ROOT / "scripts" / "monthly_strategy_audit.py",
            AUTOPSY_PATH,
            Path(__file__).resolve(),
        ]
        for path in targets:
            violations = scan_python_no_comments_or_docstrings(path)
            self.assertEqual(violations, [], msg=f"Violations in {path.name}: {violations}")


if __name__ == "__main__":
    unittest.main()

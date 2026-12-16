from __future__ import annotations

import importlib.util
import json
from pathlib import Path
import tempfile
import unittest

import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parent.parent
SKILL_SCRIPTS = ROOT / ".agents" / "skills" / "quant-entry-optimizer" / "scripts"


def _load_module(name: str, path: Path):
    spec = importlib.util.spec_from_file_location(name, str(path))
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


autopsy = _load_module("entry_autopsy", SKILL_SCRIPTS / "entry_autopsy.py")
ab_cmp = _load_module("ab_compare_manifests", SKILL_SCRIPTS / "ab_compare_manifests.py")


class _StubStream:
    def __init__(self, t_msc: list[int], bid: list[float], ask: list[float]) -> None:
        self._t = np.asarray(t_msc, dtype=np.int64)
        self._b = np.asarray(bid, dtype=np.float64)
        self._a = np.asarray(ask, dtype=np.float64)

    def slice_after(self, start_msc: int, max_days: int = 7):
        horizon = start_msc + max_days * 86_400_000
        i0 = int(np.searchsorted(self._t, start_msc, side="right"))
        i1 = int(np.searchsorted(self._t, horizon, side="right"))
        return self._t[i0:i1], self._b[i0:i1], self._a[i0:i1], True


class QuantEntryOptimizerToolsTests(unittest.TestCase):
    def test_canonical_lifecycle_normalizes_prices_and_levels(self) -> None:
        raw = "BE1.2R(sl=64512.8) -> Part50%@65100.5 -> Ext1(sl=64800)"
        self.assertEqual(autopsy._canonical_lifecycle(raw), "BE1.2R -> Part50% -> Ext1")
        self.assertEqual(autopsy._canonical_lifecycle("TP@89950.2"), "TP")
        self.assertEqual(autopsy._canonical_lifecycle(""), "(none)")
        self.assertEqual(autopsy._canonical_note("Major EQL x2 (3607.42)"), "Major EQL x2")
        sample = pd.DataFrame(
            [
                {"outcome": "TP", "r_mult": 1.6},
                {"outcome": "BE", "r_mult": 0.05},
                {"outcome": "SL", "r_mult": -1.0},
                {"outcome": "TRAIL", "r_mult": 1.4},
            ]
        )
        self.assertAlmostEqual(autopsy._group_stats(sample)["wr_pct"], 50.0, places=2)
        self.assertAlmostEqual(ab_cmp._metrics(sample)["wr_pct"], 50.0, places=2)

    def test_sl_pathology_buy_sell_symmetry(self) -> None:
        t0 = pd.Timestamp("2026-12-01T10:00:00Z")
        t1 = pd.Timestamp("2026-12-01T10:30:00Z")
        m0 = int(t0.timestamp() * 1000)
        m1 = int(t1.timestamp() * 1000)

        buy_stream = _StubStream(
            [m0 + 1000, m0 + 60_000, m1, m1 + 60_000, m1 + 300_000],
            [102.0, 90.0, 90.0, 86.0, 112.0],
            [102.5, 90.5, 90.5, 86.5, 112.5],
        )
        sell_stream = _StubStream(
            [m0 + 1000, m0 + 60_000, m1, m1 + 60_000, m1 + 300_000],
            [97.5, 109.5, 109.5, 113.5, 87.5],
            [98.0, 110.0, 110.0, 114.0, 88.0],
        )
        df = pd.DataFrame(
            [
                {
                    "symbol": "SYM_BUY",
                    "flow_id": "X1",
                    "side": "buy",
                    "entry_utc": t0,
                    "exit_utc": t1,
                    "entry": 100.0,
                    "sl": 90.0,
                    "tp": 115.0,
                    "risk": 10.0,
                    "outcome": "SL",
                    "r_mult": -1.0,
                    "lifecycle_note": "direct_sl",
                },
                {
                    "symbol": "SYM_SELL",
                    "flow_id": "X1",
                    "side": "sell",
                    "entry_utc": t0,
                    "exit_utc": t1,
                    "entry": 100.0,
                    "sl": 110.0,
                    "tp": 85.0,
                    "risk": 10.0,
                    "outcome": "SL",
                    "r_mult": -1.0,
                    "lifecycle_note": "direct_sl",
                },
            ]
        )
        enriched = autopsy._enrich_excursions(df, {"SYM_BUY": buy_stream, "SYM_SELL": sell_stream})
        self.assertEqual(enriched.loc[0, "sl_pathology"], "STOP_HUNT_INDUCEMENT")
        self.assertEqual(enriched.loc[1, "sl_pathology"], "STOP_HUNT_INDUCEMENT")
        self.assertAlmostEqual(float(enriched.loc[0, "mfe_r"]), float(enriched.loc[1, "mfe_r"]), places=3)
        self.assertAlmostEqual(float(enriched.loc[0, "post_sl_extra_mae_r"]), float(enriched.loc[1, "post_sl_extra_mae_r"]), places=3)

    def test_sl_giveback_and_no_local_path_classification(self) -> None:
        t0 = pd.Timestamp("2026-12-01T10:00:00Z")
        t1 = pd.Timestamp("2026-12-01T11:00:00Z")
        m0 = int(t0.timestamp() * 1000)
        m1 = int(t1.timestamp() * 1000)
        gb_stream = _StubStream(
            [m0 + 1000, m0 + 60_000, m1, m1 + 60_000],
            [109.0, 90.0, 90.0, 82.0],
            [109.5, 90.5, 90.5, 82.5],
        )
        empty_stream = _StubStream([], [], [])
        df = pd.DataFrame(
            [
                {
                    "symbol": "GB",
                    "flow_id": "X1",
                    "side": "buy",
                    "entry_utc": t0,
                    "exit_utc": t1,
                    "entry": 100.0,
                    "sl": 90.0,
                    "tp": 116.0,
                    "risk": 10.0,
                    "outcome": "SL",
                    "r_mult": -1.0,
                    "lifecycle_note": "direct_sl",
                },
                {
                    "symbol": "OLD",
                    "flow_id": "X1",
                    "side": "buy",
                    "entry_utc": t0,
                    "exit_utc": t1,
                    "entry": 100.0,
                    "sl": 90.0,
                    "tp": 116.0,
                    "risk": 10.0,
                    "outcome": "SL",
                    "r_mult": -1.0,
                    "lifecycle_note": "direct_sl",
                },
            ]
        )
        enriched = autopsy._enrich_excursions(df, {"GB": gb_stream, "OLD": empty_stream})
        self.assertEqual(enriched.loc[0, "sl_pathology"], "GIVEBACK_OPPOSING_BARRIER")
        self.assertAlmostEqual(float(enriched.loc[0, "mfe_r"]), 0.9, places=3)
        self.assertEqual(enriched.loc[1, "sl_pathology"], "NO_LOCAL_PRICE_PATH")

    def test_ab_compare_matches_and_computes_rejected_expectancy(self) -> None:
        base_trades = [
            {"symbol": "XAUUSDc", "flow_id": "X1", "side": "buy", "entry_utc": "2026-12-01T08:00:00+00:00", "exit_utc": "2026-12-01T09:00:00+00:00", "outcome": "TP", "r_mult": 1.6, "tick_exact": True},
            {"symbol": "XAUUSDc", "flow_id": "X1", "side": "buy", "entry_utc": "2026-12-02T08:00:00.250000+00:00", "exit_utc": "2026-12-02T09:00:00.500000+00:00", "outcome": "SL", "r_mult": -1.0, "tick_exact": True},
            {"symbol": "XAUUSDc", "flow_id": "X1", "side": "sell", "entry_utc": "2026-12-03T08:00:00+00:00", "exit_utc": "2026-12-03T09:00:00+00:00", "outcome": "SL", "r_mult": -1.0, "tick_exact": True},
            {"symbol": "XAUUSDc", "flow_id": "X1", "side": "sell", "entry_utc": "2026-12-04T08:00:00+00:00", "exit_utc": "2026-12-04T09:00:00+00:00", "outcome": "OPEN", "r_mult": 0.0, "tick_exact": True},
        ]
        cand_trades = [
            {"symbol": "XAUUSDc", "flow_id": "X1", "side": "buy", "entry_utc": "2026-12-01T08:10:00+00:00", "exit_utc": "2026-12-01T09:00:00+00:00", "outcome": "TP", "r_mult": 1.6, "tick_exact": True},
        ]
        with tempfile.TemporaryDirectory() as td:
            bp = Path(td) / "base.json"
            cp = Path(td) / "cand.json"
            bp.write_text(json.dumps({"start_utc": "2026-12-01T00:00:00+00:00", "trades": base_trades}), encoding="utf-8")
            cp.write_text(json.dumps({"start_utc": "2026-12-01T00:00:00+00:00", "trades": cand_trades}), encoding="utf-8")
            _, b_df = ab_cmp._load_closed_df(bp, {"X1"})
            _, c_df = ab_cmp._load_closed_df(cp, {"X1"})
            self.assertEqual(len(b_df), 3)
            self.assertEqual(len(c_df), 1)
            removed, added, matched = ab_cmp._match_trades(b_df, c_df)
            self.assertEqual(len(matched), 1)
            self.assertEqual(len(added), 0)
            self.assertEqual(len(removed), 2)
            self.assertAlmostEqual(float(removed["r_mult"].mean()), -1.0, places=4)

    def test_deep_early_entry_wrong_bias_and_empty_fail_closed(self) -> None:
        t0 = pd.Timestamp("2026-12-01T10:00:00Z")
        t1 = pd.Timestamp("2026-12-01T11:00:00Z")
        m0 = int(t0.timestamp() * 1000)
        m1 = int(t1.timestamp() * 1000)
        deep_stream = _StubStream(
            [m0 + 1000, m1, m1 + 60_000, m1 + 120_000],
            [101.0, 90.0, 80.0, 111.0],
            [101.5, 90.5, 80.5, 111.5],
        )
        wrong_stream = _StubStream(
            [m0 + 1000, m1, m1 + 60_000, m1 + 120_000],
            [101.0, 90.0, 75.0, 82.0],
            [101.5, 90.5, 75.5, 82.5],
        )
        df = pd.DataFrame(
            [
                {"symbol": "DEEP", "flow_id": "X1", "side": "buy", "entry_utc": t0, "exit_utc": t1, "entry": 100.0, "sl": 90.0, "tp": 115.0, "risk": 10.0, "outcome": "SL", "r_mult": -1.0, "lifecycle_note": "direct_sl"},
                {"symbol": "WRONG", "flow_id": "X1", "side": "buy", "entry_utc": t0, "exit_utc": t1, "entry": 100.0, "sl": 90.0, "tp": 115.0, "risk": 10.0, "outcome": "SL", "r_mult": -1.0, "lifecycle_note": "direct_sl"},
            ]
        )
        enriched = autopsy._enrich_excursions(df, {"DEEP": deep_stream, "WRONG": wrong_stream})
        self.assertEqual(enriched.loc[0, "sl_pathology"], "DEEP_EARLY_ENTRY")
        self.assertEqual(enriched.loc[1, "sl_pathology"], "WRONG_BIAS_OR_CHASE")

        empty_stats = autopsy._group_stats(pd.DataFrame())
        self.assertEqual(empty_stats["n"], 0)
        self.assertEqual(ab_cmp._metrics(pd.DataFrame())["n"], 0)

    def test_autopsy_and_ab_compare_report_rolling_sl_drift(self) -> None:
        import contextlib
        import io
        from unittest.mock import patch

        plan = [
            ("2026-12-01", "TP", 1.6),
            ("2026-12-01", "TP", 1.6),
            ("2026-12-02", "TP", 1.6),
            ("2026-12-02", "SL", -1.0),
            ("2026-12-03", "TP", 1.6),
            ("2026-12-04", "SL", -1.0),
            ("2026-12-05", "SL", -1.0),
            ("2026-12-05", "SL", -1.0),
            ("2026-12-06", "SL", -1.0),
            ("2026-12-06", "SL", -1.0),
        ]
        base_trades = []
        for idx, (d_str, oc, r_val) in enumerate(plan):
            base_trades.append(
                {
                    "symbol": "XAUUSDc",
                    "flow_id": "X1",
                    "side": "buy" if idx % 2 == 0 else "sell",
                    "entry_utc": f"{d_str}T{8 + (idx % 4):02d}:00:00+00:00",
                    "exit_utc": f"{d_str}T{9 + (idx % 4):02d}:00:00+00:00",
                    "entry": 2650.0,
                    "sl": 2640.0,
                    "tp": 2666.0,
                    "risk": 10.0,
                    "outcome": oc,
                    "r_mult": r_val,
                    "tick_exact": True,
                    "note": "order_block",
                    "lifecycle_note": "direct_sl" if oc == "SL" else "TP",
                }
            )
        cand_trades = [t for t in base_trades if not (t["outcome"] == "SL" and t["entry_utc"] >= "2026-12-05")]

        with tempfile.TemporaryDirectory() as td:
            bp = Path(td) / "base.json"
            cp = Path(td) / "cand.json"
            out_json = Path(td) / "autopsy.json"
            bp.write_text(json.dumps({"start_utc": "2026-12-01T00:00:00+00:00", "trades": base_trades}), encoding="utf-8")
            cp.write_text(json.dumps({"start_utc": "2026-12-01T00:00:00+00:00", "trades": cand_trades}), encoding="utf-8")

            buf_autopsy = io.StringIO()
            with patch.object(autopsy, "_load_symbol_streams", return_value={}), patch(
                "sys.argv",
                ["entry_autopsy.py", "--manifest", str(bp), "--flows", "X1", "--out-json", str(out_json)],
            ), contextlib.redirect_stdout(buf_autopsy):
                rc_a = autopsy.main()
            self.assertEqual(rc_a, 0)
            self.assertIn("TEMPORAL SL DRIFT & TAIL CREEP", buf_autopsy.getvalue())
            saved = json.loads(out_json.read_text(encoding="utf-8"))
            self.assertEqual(saved["sl_drift"]["overall"]["drift_status"], "CREEPING_SL_ALERT")
            self.assertEqual(saved["sl_drift"]["by_flow"]["X1"]["drift_status"], "CREEPING_SL_ALERT")

            buf_ab = io.StringIO()
            with patch(
                "sys.argv",
                ["ab_compare_manifests.py", "--baseline", str(bp), "--candidate", str(cp), "--flows", "X1"],
            ), contextlib.redirect_stdout(buf_ab):
                rc_b = ab_cmp.main()
            self.assertEqual(rc_b, 0)
            out_txt = buf_ab.getvalue()
            self.assertIn("ROLLING SL DRIFT & TAIL CREEP COMPARISON", out_txt)
            self.assertIn("[5] No New Tail SL Creep        : PASS", out_txt)


if __name__ == "__main__":
    unittest.main()

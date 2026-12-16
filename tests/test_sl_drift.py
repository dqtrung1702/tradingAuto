from __future__ import annotations

from datetime import datetime, timedelta, timezone
from decimal import Decimal
import json
from pathlib import Path
import random
import sqlite3
import tempfile
import unittest

import pandas as pd

from app.paper_store import PaperStore
from app.sl_drift import compute_rolling_sl_drift, format_sl_drift_badge
import scripts.monthly_strategy_audit as monthly_audit


class RollingSLDriftUnitTests(unittest.TestCase):
    def test_empty_invalid_and_open_only_fail_closed(self) -> None:
        for empty_in in (None, [], pd.DataFrame()):
            res = compute_rolling_sl_drift(empty_in)
            self.assertEqual(res["n"], 0)
            self.assertEqual(res["active_days"], 0)
            self.assertEqual(res["drift_status"], "INSUFFICIENT_SAMPLE")
            self.assertFalse(res["alert"])
            self.assertIn("Ít mẫu", format_sl_drift_badge(res))
            json.dumps(res, allow_nan=False)

        open_and_bad = [
            {"entry_utc": "2026-12-01T08:00:00Z", "outcome": "OPEN"},
            {"entry_utc": "not-a-date", "outcome": "SL"},
            {"entry_utc": None, "outcome": "TP"},
            {"entry_utc": "2026-12-01T09:00:00Z", "outcome": None},
        ]
        res_open = compute_rolling_sl_drift(open_and_bad)
        self.assertEqual(res_open["n"], 0)
        self.assertEqual(res_open["drift_status"], "INSUFFICIENT_SAMPLE")
        self.assertFalse(res_open["alert"])

    def test_sample_size_and_active_day_boundaries(self) -> None:
        seven_trades = [
            {"entry_utc": f"2026-12-0{d}T10:00:00Z", "outcome": "TP" if d <= 4 else "SL"}
            for d in range(1, 8)
        ]
        res_small_n = compute_rolling_sl_drift(seven_trades)
        self.assertEqual(res_small_n["n"], 7)
        self.assertEqual(res_small_n["drift_status"], "INSUFFICIENT_SAMPLE")

        three_days_twelve_trades = [
            {"entry_utc": f"2026-12-0{1 + (i // 4)}T{10 + (i % 4):02d}:00:00Z", "outcome": "SL" if i >= 6 else "TP"}
            for i in range(12)
        ]
        res_few_days = compute_rolling_sl_drift(three_days_twelve_trades)
        self.assertEqual(res_few_days["n"], 12)
        self.assertEqual(res_few_days["active_days"], 3)
        self.assertEqual(res_few_days["drift_status"], "INSUFFICIENT_SAMPLE")

    def test_adaptive_tail_window_when_last_days_are_sparse(self) -> None:
        counts_per_day = [2, 2, 2, 2, 2, 1, 1, 1]
        outcomes_per_day = [
            ["TP", "TP"],
            ["TP", "SL"],
            ["TP", "TP"],
            ["TP", "TP"],
            ["TP", "SL"],
            ["SL"],
            ["SL"],
            ["SL"],
        ]
        rows = []
        base_dt = datetime(2026, 12, 1, 8, 0, tzinfo=timezone.utc)
        for day_idx, day_ocs in enumerate(outcomes_per_day):
            self.assertEqual(len(day_ocs), counts_per_day[day_idx])
            for h_idx, oc in enumerate(day_ocs):
                rows.append(
                    {
                        "entry_utc": (base_dt + timedelta(days=day_idx, hours=h_idx)).isoformat(),
                        "outcome": oc,
                    }
                )
        res = compute_rolling_sl_drift(rows)
        self.assertEqual(res["active_days"], 8)
        self.assertEqual(res["tail_days"], 3)
        self.assertEqual(res["tail_n"], 3)
        self.assertEqual(res["prior_n"], 10)
        self.assertEqual(res["drift_status"], "CREEPING_SL_ALERT")
        self.assertTrue(res["alert"])
        self.assertIn("🔴", format_sl_drift_badge(res))

    def test_detects_creeping_sl_even_when_overall_sl_rate_is_moderate_and_order_shuffled(self) -> None:
        daily_plan = [
            ("2026-12-01", ["TP", "TP"]),
            ("2026-12-02", ["TP", "TP"]),
            ("2026-12-03", ["TP", "SL"]),
            ("2026-12-04", ["TP", "TP"]),
            ("2026-12-07", ["TP", "SL"]),
            ("2026-12-08", ["TP", "SL"]),
            ("2026-12-09", ["SL", "SL"]),
            ("2026-12-10", ["SL", "TP"]),
            ("2026-12-11", ["SL", "SL"]),
        ]
        ordered_rows = []
        for d_str, ocs in daily_plan:
            for idx, oc in enumerate(ocs):
                ordered_rows.append({"entry_utc": f"{d_str}T{9 + idx:02d}:00:00+00:00", "outcome": oc})

        res_ordered = compute_rolling_sl_drift(ordered_rows)
        self.assertEqual(res_ordered["n"], 18)
        self.assertLess(res_ordered["overall_sl_pct"], 55.0)
        self.assertEqual(res_ordered["drift_status"], "CREEPING_SL_ALERT")
        self.assertTrue(res_ordered["alert"])
        self.assertGreaterEqual(res_ordered["daily_sl_slope_pct_per_day"], 4.0)
        self.assertGreaterEqual(res_ordered["tail_sl_pct"], 65.0)
        self.assertGreaterEqual(res_ordered["tail_sl_delta_pct"], 20.0)
        self.assertEqual(res_ordered["tail_sl_trade_streak"], 2)

        shuffled_rows = list(ordered_rows)
        rng = random.Random(42)
        rng.shuffle(shuffled_rows)
        res_shuffled = compute_rolling_sl_drift(shuffled_rows)
        self.assertEqual(res_ordered, res_shuffled)
        json.dumps(res_ordered, allow_nan=False)

    def test_flat_high_sl_is_stable_not_false_positive_creep(self) -> None:
        rows = []
        for d in range(1, 9):
            rows.append({"entry_utc": f"2026-12-{d:02d}T09:00:00Z", "outcome": "SL"})
            rows.append({"entry_utc": f"2026-12-{d:02d}T12:00:00Z", "outcome": "SL"})
            rows.append({"entry_utc": f"2026-12-{d:02d}T15:00:00Z", "outcome": "TP"})
        res = compute_rolling_sl_drift(rows)
        self.assertEqual(res["drift_status"], "STABLE")
        self.assertFalse(res["alert"])
        self.assertAlmostEqual(res["daily_sl_slope_pct_per_day"], 0.0, places=2)
        self.assertAlmostEqual(res["tail_sl_delta_pct"], 0.0, places=2)
        self.assertIn("✅", format_sl_drift_badge(res))

    def test_improving_watch_and_intraday_50pct_streak_boundary(self) -> None:
        improving_plan = [
            ("2026-12-01", ["SL", "SL"]),
            ("2026-12-02", ["SL", "SL"]),
            ("2026-12-03", ["SL", "TP"]),
            ("2026-12-04", ["SL", "TP"]),
            ("2026-12-05", ["TP", "TP"]),
            ("2026-12-06", ["TP", "SL"]),
        ]
        imp_rows = [
            {"entry_utc": f"{d}T{10 + i:02d}:00:00Z", "outcome": oc}
            for d, ocs in improving_plan
            for i, oc in enumerate(ocs)
        ]
        res_imp = compute_rolling_sl_drift(imp_rows)
        self.assertEqual(res_imp["drift_status"], "IMPROVING")
        self.assertFalse(res_imp["alert"])
        self.assertLessEqual(res_imp["daily_sl_slope_pct_per_day"], -3.0)
        self.assertEqual(res_imp["tail_sl_day_streak"], 0)
        self.assertIn("🟢", format_sl_drift_badge(res_imp))

        watch_plan = [
            ("2026-12-01", ["TP", "TP"]),
            ("2026-12-02", ["TP", "SL"]),
            ("2026-12-03", ["TP", "SL"]),
            ("2026-12-04", ["TP", "TP"]),
            ("2026-12-05", ["SL", "TP"]),
            ("2026-12-06", ["SL", "SL", "TP"]),
        ]
        watch_rows = [
            {"entry_utc": f"{d}T{10 + i:02d}:00:00Z", "outcome": oc}
            for d, ocs in watch_plan
            for i, oc in enumerate(ocs)
        ]
        res_watch = compute_rolling_sl_drift(watch_rows)
        self.assertEqual(res_watch["drift_status"], "WATCH")
        self.assertFalse(res_watch["alert"])
        self.assertIn("🟡", format_sl_drift_badge(res_watch))

    def test_cross_schema_sqlite_and_tuning_dataframe_compatibility(self) -> None:
        base_msc = int(datetime(2026, 12, 1, 9, 0, tzinfo=timezone.utc).timestamp() * 1000)
        sqlite_rows = []
        tuning_rows = []
        plan = [
            ("take_profit", "WIN"),
            ("trailing_profit", "WIN"),
            ("break_even", "BE"),
            ("take_profit", "WIN"),
            ("stop_loss", "LOSS"),
            ("take_profit", "WIN"),
            ("stop_loss", "LOSS"),
            ("stop_loss", "LOSS"),
            ("stop_loss", "LOSS"),
            ("stop_loss", "LOSS"),
        ]
        for idx, (sql_oc, tune_oc) in enumerate(plan):
            day_off = idx // 2
            hr_off = idx % 2
            msc = base_msc + day_off * 86_400_000 + hr_off * 3_600_000
            sqlite_rows.append({"closed_at_msc": msc, "outcome": sql_oc})
            tuning_rows.append(
                {
                    "entry_time": pd.Timestamp(msc, unit="ms", tz="UTC"),
                    "out_16": tune_oc,
                }
            )
        res_sql = compute_rolling_sl_drift(sqlite_rows)
        res_tune = compute_rolling_sl_drift(pd.DataFrame(tuning_rows))
        self.assertEqual(res_sql["drift_status"], "CREEPING_SL_ALERT")
        self.assertEqual(res_sql, res_tune)

    def test_monthly_audit_emits_creeping_sl_drift_flag_for_degrading_flow(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            live_db = root / "data" / "paper_trading.sqlite3"
            store = PaperStore(live_db)
            store.initialize(initial_balance=Decimal("4000"), leverage=500)

            now_utc = datetime.now(timezone.utc)
            plan = [
                (12, [150.0, 150.0]),
                (10, [150.0, -100.0]),
                (8, [150.0, 150.0]),
                (6, [150.0, -100.0]),
                (4, [-100.0, -100.0]),
                (2, [-100.0, -100.0]),
            ]
            conn = sqlite3.connect(str(live_db))
            try:
                pid_idx = 0
                for days_ago, pnls in plan:
                    for h_i, pnl in enumerate(pnls):
                        pid_idx += 1
                        pid = f"x1_creep_{pid_idx}"
                        c_dt = now_utc - timedelta(days=days_ago) + timedelta(hours=h_i)
                        c_msc = int(c_dt.timestamp() * 1000)
                        reason = "take_profit" if pnl > 0 else "stop_loss"
                        exit_px = "2666.0" if pnl > 0 else "2640.0"
                        conn.execute(
                            "INSERT INTO closed_trades (position_id, symbol, side, volume, entry_price, stop_loss, take_profit, "
                            "opened_at_msc, margin_used, exit_price, closed_at_msc, reason, realized_pnl) "
                            "VALUES (?, 'XAUUSDc', 'buy', '0.10', '2650.0', '2640.0', '2666.0', ?, '10.0', ?, ?, ?, ?)",
                            (pid, c_msc - 600_000, exit_px, c_msc, reason, str(pnl)),
                        )
                        conn.execute(
                            "INSERT INTO paper_position_owners (position_id, origin, cycle_id, fill_index) VALUES (?, 'auto_x1', NULL, 1)",
                            (pid,),
                        )
                conn.commit()
            finally:
                conn.close()

            md_text, summary = monthly_audit.generate_audit_report(days=30, root_dir=root, live_db_path=live_db)
            self.assertIn("XAUUSDc:X1", summary["creeping_sl_alerts"])
            self.assertTrue(any("CREEPING_SL_DRIFT — XAUUSDc X1" in fl for fl in summary["flags"]))
            self.assertIn("Độ Dốc SL (Drift)", md_text)


if __name__ == "__main__":
    unittest.main()

from __future__ import annotations

import unittest
from datetime import datetime, timedelta, timezone
from unittest.mock import patch

from scripts import run_daily_ops_cli, run_monthly_audit_cli

VN_TZ = timezone(timedelta(hours=7))


class TestCliAutomationRunners(unittest.TestCase):
    def test_daily_commands_tuesday_runs_all_symbols(self) -> None:
        tuesday = datetime(2026, 12, 29, 4, 0, tzinfo=VN_TZ)
        cmds = run_daily_ops_cli.build_daily_commands(tuesday, days=14, promo_days=30)
        self.assertEqual(len(cmds), 4)
        self.assertEqual(cmds[0][1:], ["scripts/tuning_run.py", "--days", "14", "--no-purge"])
        self.assertEqual(
            cmds[1][1:],
            ["tools/parity_drift_audit.py", "--run-backtest", "--since-vn", "2026-12-28 04:00"],
        )
        self.assertEqual(cmds[2][1:], ["scripts/daily_flow_promotion_audit.py", "--days", "30"])
        self.assertEqual(cmds[3][1:], ["tools/agent_bus.py", "build", "--quiet"])

    def test_daily_commands_monday_limits_parity_to_btc(self) -> None:
        monday = datetime(2026, 12, 28, 4, 0, tzinfo=VN_TZ)
        cmds = run_daily_ops_cli.build_daily_commands(monday)
        self.assertEqual(
            cmds[1][1:],
            [
                "tools/parity_drift_audit.py",
                "--run-backtest",
                "--since-vn",
                "2026-12-27 04:00",
                "--symbols",
                "BTCUSDc",
            ],
        )

    def test_daily_main_fail_closed_on_first_failure(self) -> None:
        with patch("scripts.run_daily_ops_cli.subprocess.call", side_effect=[2, 0, 0, 0]) as mock_call:
            rc = run_daily_ops_cli.main([])
        self.assertEqual(rc, 2)
        self.assertEqual(mock_call.call_count, 1)

    def test_monthly_commands_and_exit_code(self) -> None:
        cmds = run_monthly_audit_cli.build_monthly_commands(days=30)
        self.assertEqual(
            [c[1:] for c in cmds],
            [
                ["scripts/monthly_strategy_audit.py", "--days", "30"],
                ["tools/agent_bus.py", "build", "--quiet", "--no-route"],
            ],
        )
        with patch("scripts.run_monthly_audit_cli.subprocess.call", side_effect=[0, 3]) as mock_call:
            rc = run_monthly_audit_cli.main(["--days", "30"])
        self.assertEqual(rc, 3)
        self.assertEqual(mock_call.call_count, 2)

    def test_dry_run_skips_subprocess(self) -> None:
        with patch("scripts.run_daily_ops_cli.subprocess.call") as mock_daily:
            self.assertEqual(run_daily_ops_cli.main(["--dry-run"]), 0)
            mock_daily.assert_not_called()
        with patch("scripts.run_monthly_audit_cli.subprocess.call") as mock_monthly:
            self.assertEqual(run_monthly_audit_cli.main(["--dry-run"]), 0)
            mock_monthly.assert_not_called()


if __name__ == "__main__":
    unittest.main()

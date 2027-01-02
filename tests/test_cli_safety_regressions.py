from __future__ import annotations

from contextlib import redirect_stderr
import io
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from scripts import (
    backfill_map_plan_history,
    build_daily_liquidity_map,
    purge_old_data,
    update_smc_params,
)
from tools import check_parquet


class CliSafetyRegressionTests(unittest.TestCase):
    def test_core_smc_cli_reports_invalid_boolean_without_traceback(self) -> None:
        stderr = io.StringIO()
        with (
            patch(
                "sys.argv",
                [
                    "update_smc_params.py",
                    "--symbol",
                    "XAUUSDc",
                    "--l2-enabled",
                    "maybe",
                ],
            ),
            patch.object(update_smc_params, "enforce_parity_lock", return_value=0),
            patch.object(update_smc_params, "update_params") as update_params,
            redirect_stderr(stderr),
        ):
            result = update_smc_params.main()

        self.assertEqual(result, 2)
        self.assertIn("boolean", stderr.getvalue())
        update_params.assert_not_called()

    def test_empty_symbol_list_does_not_write_liquidity_map(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            output = Path(tmp) / "map.json"
            output.write_text('{"symbols":{"XAUUSDc":{"last_price":1}}}', encoding="utf-8")
            settings = type("Settings", (), {"ohlcv_dir": str(Path(tmp) / "ohlcv")})()
            with (
                patch(
                    "sys.argv",
                    [
                        "build_daily_liquidity_map.py",
                        "--symbols",
                        " , ",
                        "--output",
                        str(output),
                        "--offline",
                    ],
                ),
                patch.object(build_daily_liquidity_map, "get_settings", return_value=settings),
                patch("app.liquidity_context.atomic_write_json") as write_map,
                redirect_stderr(io.StringIO()),
                self.assertRaises(SystemExit),
            ):
                build_daily_liquidity_map.main()

            write_map.assert_not_called()
            self.assertEqual(
                output.read_text(encoding="utf-8"),
                '{"symbols":{"XAUUSDc":{"last_price":1}}}',
            )

    def test_negative_ohlcv_retention_floor_is_rejected_before_purge(self) -> None:
        with (
            patch(
                "sys.argv",
                [
                    "purge_old_data.py",
                    "--min-ohlcv-bars",
                    "-1",
                    "--no-clean-reports",
                    "--no-vacuum-db",
                ],
            ),
            patch.object(purge_old_data, "load_protected_journal_artifacts") as load_artifacts,
            patch.object(purge_old_data, "purge_parquet_ticks", return_value=(0, 0.0)) as purge_ticks,
            patch.object(purge_old_data, "purge_old_ohlcv", return_value=(0, 0, 0.0)) as purge_ohlcv,
            patch.object(purge_old_data, "purge_stale_vector_mmap", return_value=(0, 0.0)),
            redirect_stderr(io.StringIO()),
            self.assertRaises(SystemExit),
        ):
            purge_old_data.main()

        load_artifacts.assert_not_called()
        purge_ticks.assert_not_called()
        purge_ohlcv.assert_not_called()

    def test_parquet_default_directory_is_repository_anchored(self) -> None:
        original_cwd = Path.cwd()
        with tempfile.TemporaryDirectory() as tmp:
            try:
                os.chdir(tmp)
                with patch.object(
                    check_parquet,
                    "check_parquet_dir",
                    return_value={"exists": True, "ok": True, "scanned": 0, "bad": []},
                ) as scan:
                    result = check_parquet.main([])
            finally:
                os.chdir(original_cwd)

        self.assertEqual(result, 0)
        self.assertEqual(
            Path(scan.call_args.args[0]).resolve(),
            Path(__file__).resolve().parents[1] / "data" / "parquet_ticks",
        )

    def test_backfill_map_plan_history_rejects_empty_symbols_before_loading_stores(self) -> None:
        stderr = io.StringIO()
        with (
            patch.object(backfill_map_plan_history, "get_settings") as get_settings,
            patch.object(backfill_map_plan_history, "ParquetOHLCVStore") as store_cls,
            redirect_stderr(stderr),
        ):
            result = backfill_map_plan_history.main(["--days", "3", "--symbols", " , "])

        self.assertEqual(result, 1)
        self.assertIn("--symbols", stderr.getvalue())
        get_settings.assert_not_called()
        store_cls.assert_not_called()


if __name__ == "__main__":
    unittest.main()

from datetime import datetime, timedelta, timezone
import json
import os
import sqlite3
import tempfile
import unittest
from pathlib import Path

from types import SimpleNamespace
from unittest.mock import patch

from fastapi.testclient import TestClient

from app.llm_audit import (
    _call_agy,
    apply_monthly_patch,
    extract_patch_from_markdown,
    get_public_llm_settings,
    run_llm_monthly_analysis,
    run_monthly_audit_pipeline_if_due,
    save_llm_settings,
)
from app.main import app
from app.trading_report import _resolve_live_flow_id, build_symbol_trading_report


def _create_test_db(db_path: Path) -> None:
    conn = sqlite3.connect(str(db_path))
    cur = conn.cursor()
    cur.execute(
        """
        CREATE TABLE closed_trades (
            position_id TEXT PRIMARY KEY,
            symbol TEXT,
            side TEXT,
            volume REAL,
            entry_price REAL,
            stop_loss REAL,
            take_profit REAL,
            exit_price REAL,
            opened_at_msc INTEGER,
            closed_at_msc INTEGER,
            reason TEXT,
            realized_pnl REAL
        )
        """
    )
    cur.execute(
        """
        CREATE TABLE open_positions (
            position_id TEXT PRIMARY KEY,
            symbol TEXT,
            side TEXT,
            volume REAL,
            entry_price REAL,
            stop_loss REAL,
            take_profit REAL,
            opened_at_msc INTEGER
        )
        """
    )
    cur.execute(
        """
        CREATE TABLE paper_position_owners (
            position_id TEXT PRIMARY KEY,
            origin TEXT
        )
        """
    )
    now_msc = 1_766_200_000_000
    cur.execute(
        "INSERT INTO closed_trades VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        ("pos_auto_1", "XAUUSDc", "buy", 0.02, 2650.0, 2640.0, 2670.0, 2670.0, now_msc - 3600_000, now_msc - 1800_000, "take_profit", 40.0),
    )
    cur.execute("INSERT INTO paper_position_owners VALUES (?, ?)", ("pos_auto_1", "auto_smc"))

    cur.execute(
        "INSERT INTO closed_trades VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        ("pos_man_1", "XAUUSDc", "sell", 0.01, 2660.0, 2670.0, 2640.0, 2670.0, now_msc - 7200_000, now_msc - 5400_000, "manual_close", -10.0),
    )
    cur.execute("INSERT INTO paper_position_owners VALUES (?, ?)", ("pos_man_1", "manual"))

    cur.execute(
        "INSERT INTO closed_trades VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        ("pos_man_2", "XAUUSDc", "buy", 0.01, 2645.0, 2635.0, 2665.0, 2655.0, now_msc - 9000_000, now_msc - 8000_000, "manual", 10.0),
    )

    cur.execute(
        "INSERT INTO open_positions VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
        ("open_auto_1", "XAUUSDc", "buy", 0.01, 2655.0, 2645.0, 2675.0, now_msc - 600_000),
    )
    cur.execute("INSERT INTO paper_position_owners VALUES (?, ?)", ("open_auto_1", "auto_l2"))

    cur.execute(
        "INSERT INTO open_positions VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
        ("open_man_1", "XAUUSDc", "sell", 0.01, 2665.0, 2675.0, 2645.0, now_msc - 300_000),
    )
    cur.execute("INSERT INTO paper_position_owners VALUES (?, ?)", ("open_man_1", "manual"))

    cur.execute(
        "INSERT INTO closed_trades VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        ("pos_legacy_1", "XAUUSDc", "buy", 0.01, 2640.0, 2630.0, 2660.0, 2650.0, now_msc - 12000_000, now_msc - 11000_000, "take_profit", 10.0),
    )
    cur.execute("INSERT INTO paper_position_owners VALUES (?, ?)", ("pos_legacy_1", "auto_x99"))

    conn.commit()
    conn.close()


class TradingReportOriginFilterTest(unittest.TestCase):
    def test_origin_filter_all_auto_manual(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            data_dir = Path(tmp)
            _create_test_db(data_dir / "paper_trading.sqlite3")

            r_all = build_symbol_trading_report("XAUUSDc", period="all", mode_filter="live", origin_filter="all", data_dir=data_dir)
            self.assertEqual(r_all["origin_filter"], "all")
            self.assertEqual(r_all["live_summary"]["count"], 4)
            self.assertEqual(len(r_all["open_positions"]), 2)
            self.assertEqual(_resolve_live_flow_id("BTCUSDc", "auto_b2_legacy"), "B2")

            r_auto = build_symbol_trading_report("XAUUSDc", period="all", mode_filter="live", origin_filter="auto", data_dir=data_dir)
            self.assertEqual(r_auto["origin_filter"], "auto")
            self.assertEqual(r_auto["live_summary"]["count"], 2)
            self.assertEqual(r_auto["live_summary"]["net_pnl"], 50.0)
            self.assertEqual(len(r_auto["equity_curve"]), 2)
            self.assertEqual(r_auto["equity_curve"][0]["eq"], 10.0)
            self.assertEqual(r_auto["equity_curve"][1]["eq"], 50.0)
            self.assertEqual(len(r_auto["recent_trades"]), 2)
            flow_ids_auto = {t["flow_id"] for t in r_auto["recent_trades"]}
            self.assertEqual(flow_ids_auto, {"X1", "X0"})
            self.assertEqual(len(r_auto["open_positions"]), 1)
            self.assertEqual(r_auto["open_positions"][0]["position_id"], "open_auto_1")

            r_man = build_symbol_trading_report("XAUUSDc", period="all", mode_filter="live", origin_filter="manual", data_dir=data_dir)
            self.assertEqual(r_man["origin_filter"], "manual")
            self.assertEqual(r_man["live_summary"]["count"], 2)
            self.assertEqual(r_man["live_summary"]["net_pnl"], 0.0)
            self.assertEqual(len(r_man["recent_trades"]), 2)
            self.assertTrue(all(t["flow_id"] == "MANUAL" for t in r_man["recent_trades"]))
            self.assertEqual(len(r_man["open_positions"]), 1)
            self.assertEqual(r_man["open_positions"][0]["position_id"], "open_man_1")
            self.assertEqual(len(r_man["by_flow"]), 1)
            self.assertEqual(r_man["by_flow"][0]["flow_id"], "MANUAL")

    def test_api_endpoint_accepts_origin_param_and_renders_ui(self) -> None:
        client = TestClient(app)
        res_html = client.get("/support")
        self.assertEqual(res_html.status_code, 200)
        self.assertIn('id="rptOriginBar"', res_html.text)
        self.assertIn('data-origin="manual"', res_html.text)
        self.assertIn('data-origin="auto"', res_html.text)
        for cid in ("rptChartEquity", "rptChartDaily", "rptChartOutcome", "rptChartFlow"):
            self.assertIn(f'id="{cid}"', res_html.text)

        res_api = client.get("/api/support/trading-report?symbol=XAUUSDc&period=30d&mode=all&origin=manual")
        self.assertEqual(res_api.status_code, 200)
        payload = res_api.json()
        self.assertEqual(payload["origin_filter"], "manual")

    def test_monthly_audit_page_and_api(self) -> None:
        client = TestClient(app)
        res_home = client.get("/")
        self.assertEqual(res_home.status_code, 200)
        self.assertIn('href="/monthly"', res_home.text)

        res_sup = client.get("/support")
        self.assertEqual(res_sup.status_code, 200)
        self.assertIn('href="/monthly"', res_sup.text)

        res_mon = client.get("/monthly")
        self.assertEqual(res_mon.status_code, 200)
        self.assertIn('id="maKpiGrid"', res_mon.text)
        self.assertIn('id="maScoreBody"', res_mon.text)
        self.assertIn('id="maMarkdownBody"', res_mon.text)

        res_api = client.get("/api/monthly-audit")
        self.assertEqual(res_api.status_code, 200)
        data = res_api.json()
        self.assertIn("summary", data)
        self.assertIn("markdown", data)
        self.assertIn("files", data)
        self.assertIn('id="maLlmPanel"', res_mon.text)
        self.assertIn('id="maLlmModel"', res_mon.text)
        self.assertNotIn('id="maLlmApiKey"', res_mon.text)

    def test_llm_settings_and_section8_generation_with_agy(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            data_dir = root / "data"
            reports_dir = root / "reports"
            prompts_dir = root / "prompts"
            (data_dir / "tuning").mkdir(parents=True, exist_ok=True)
            reports_dir.mkdir(parents=True, exist_ok=True)
            prompts_dir.mkdir(parents=True, exist_ok=True)

            saved = save_llm_settings(
                model="gemini-4-carbon",
                data_dir=data_dir,
            )
            self.assertEqual(saved["provider"], "agy")
            self.assertEqual(saved["model"], "gemini-4-carbon")
            self.assertTrue(saved["ready"])

            pub = get_public_llm_settings(data_dir=data_dir)
            self.assertEqual(pub["model"], "gemini-4-carbon")

            latest_md = reports_dir / "monthly_strategy_audit_latest.md"
            month_md = reports_dir / "monthly_strategy_audit_2026_12.md"
            base = "# BÁO CÁO\n\n## 1. Tổng quan\nOK\n\n## 8. Cũ\nNội dung cũ"
            latest_md.write_text(base, encoding="utf-8")
            month_md.write_text(base, encoding="utf-8")
            (data_dir / "tuning" / "monthly_audit_summary.json").write_text('{"window_days": 30}', encoding="utf-8")
            (prompts_dir / "monthly_strategy_audit.md").write_text("Prompt test", encoding="utf-8")

            with patch("app.llm_audit._call_agy", return_value="## 8. Đánh giá Mới\n- Giữ nguyên kiến trúc."):
                res = run_llm_monthly_analysis(root_dir=root, data_dir=data_dir)
            self.assertEqual(res["status"], "ok")
            self.assertEqual(res["provider"], "agy")
            updated = latest_md.read_text(encoding="utf-8")
            self.assertIn("## 8. Đánh giá Mới", updated)
            self.assertNotIn("Nội dung cũ", updated)
            self.assertEqual(month_md.read_text(encoding="utf-8"), updated)

    def test_extract_and_apply_monthly_patch(self) -> None:
        md = """## 8. Đề xuất
```json:radartrading_patch
{
  "summary": "Tăng min score XAUUSDc lên 2.75",
  "plan_overrides": {
    "XAUUSDc": {"base_min_pool_score": 2.75, "disallowed_key": 999}
  },
  "flow_mode_changes": []
}
```"""
        patch = extract_patch_from_markdown(md)
        self.assertIsNotNone(patch)
        self.assertEqual(patch["plan_overrides"]["XAUUSDc"]["base_min_pool_score"], 2.75)

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            data_dir = root / "data"
            configs_dir = root / "configs"
            configs_dir.mkdir(parents=True, exist_ok=True)
            (configs_dir / "symbol_plan_overrides.json").write_text('{"XAUUSDc": {"base_min_pool_score": 2.5}}', encoding="utf-8")

            res = apply_monthly_patch(patch, root_dir=root, data_dir=data_dir)
            self.assertTrue(res["ok"])
            self.assertEqual(res["applied_plan_overrides"]["XAUUSDc"], {"base_min_pool_score": 2.75})
            self.assertNotIn("disallowed_key", res["applied_plan_overrides"]["XAUUSDc"])
            self.assertTrue(list((data_dir / "tuning" / "backups").glob("symbol_plan_overrides_*.json")))
            self.assertTrue((data_dir / "tuning" / "monthly_approvals.jsonl").exists())

    def test_read_monthly_audit_payload_formats_generated_at_vn(self) -> None:
        from app.main import _read_monthly_audit_payload

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            tuning_dir = root / "data" / "tuning"
            reports_dir = root / "reports"
            tuning_dir.mkdir(parents=True, exist_ok=True)
            reports_dir.mkdir(parents=True, exist_ok=True)
            (tuning_dir / "monthly_audit_summary.json").write_text(
                '{"generated_at": "2026-12-20T05:30:15+00:00"}',
                encoding="utf-8",
            )
            (reports_dir / "monthly_strategy_audit_latest.md").write_text("# Audit", encoding="utf-8")

            orig_cwd = os.getcwd()
            try:
                os.chdir(root)
                payload = _read_monthly_audit_payload()
            finally:
                os.chdir(orig_cwd)

            self.assertEqual(payload["generated_at_vn"], "20/12/2026 12:30:15")

        client = TestClient(app)
        res_mon = client.get("/monthly")
        self.assertIn('id="maApproveRestartBtn"', res_mon.text)

    def test_agy_cli_provider_settings_and_execution(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            data_dir = root / "data"
            reports_dir = root / "reports"
            prompts_dir = root / "prompts"
            (data_dir / "tuning").mkdir(parents=True, exist_ok=True)
            reports_dir.mkdir(parents=True, exist_ok=True)
            prompts_dir.mkdir(parents=True, exist_ok=True)

            pub_default = get_public_llm_settings(data_dir=data_dir)
            self.assertEqual(pub_default["provider"], "agy")
            self.assertEqual(pub_default["model"], "gemini-4-carbon")

            saved = save_llm_settings(model="gemini-4-carbon", data_dir=data_dir)
            self.assertEqual(saved["provider"], "agy")
            self.assertEqual(saved["model"], "gemini-4-carbon")
            self.assertTrue(saved["ready"])

            latest_md = reports_dir / "monthly_strategy_audit_latest.md"
            latest_md.write_text("# BÁO CÁO\n\n## 1. Tổng quan\nOK", encoding="utf-8")
            (data_dir / "tuning" / "monthly_audit_summary.json").write_text('{"window_days": 30}', encoding="utf-8")
            (prompts_dir / "monthly_strategy_audit.md").write_text("Prompt test", encoding="utf-8")

            with patch("app.llm_audit._call_agy", return_value="## 8. Đánh giá từ agy\n- Tốt.") as mocked_agy:
                res = run_llm_monthly_analysis(root_dir=root, data_dir=data_dir)
            self.assertEqual(res["status"], "ok")
            self.assertEqual(res["provider"], "agy")
            mocked_agy.assert_called_once()
            self.assertIn("## 8. Đánh giá từ agy", latest_md.read_text(encoding="utf-8"))

    def test_call_agy_parses_json_and_handles_errors(self) -> None:
        with patch("app.llm_audit.shutil.which", return_value=None):
            with self.assertRaises(ValueError):
                _call_agy("gemini-4-carbon", "sys", "usr")

        with patch("app.llm_audit.shutil.which", return_value="C:/bin/agy.cmd"):
            ok_json = SimpleNamespace(returncode=0, stdout='{"response": "## 8. Kết quả JSON"}', stderr="")
            with patch("subprocess.run", return_value=ok_json) as run_mock:
                out = _call_agy("gemini-4-carbon", "sys", "usr")
            self.assertEqual(out, "## 8. Kết quả JSON")
            self.assertIn("--model", run_mock.call_args[0][0])

            ok_stream = SimpleNamespace(
                returncode=0,
                stdout="\n".join(
                    [
                        json.dumps({"event": "init"}),
                        json.dumps(
                            {
                                "event": "result",
                                "result": {"status": "SUCCESS", "response": "## 8. Kết quả Stream"},
                            }
                        ),
                    ]
                ),
                stderr="",
            )
            with patch("subprocess.run", return_value=ok_stream) as stream_mock:
                out_stream = _call_agy("gemini-4-carbon", "sys", "usr")
            self.assertEqual(out_stream, "## 8. Kết quả Stream")
            stream_cmd = stream_mock.call_args[0][0]
            self.assertIn("--input-format", stream_cmd)
            self.assertIn("stream-json", stream_cmd)
            self.assertNotIn("-p", stream_cmd)
            stream_in = json.loads(stream_mock.call_args.kwargs["input"].strip())
            self.assertEqual(stream_in["event"], "user")
            self.assertIn("sys", stream_in["message"]["content"])
            self.assertIn("usr", stream_in["message"]["content"])

            err_stream = SimpleNamespace(
                returncode=0,
                stdout=json.dumps(
                    {
                        "event": "result",
                        "result": {"status": "ERROR", "response": "", "error": "bad stream"},
                    }
                ),
                stderr="",
            )
            with patch("subprocess.run", return_value=err_stream):
                with self.assertRaisesRegex(ValueError, "bad stream"):
                    _call_agy("gemini-4-carbon", "sys", "usr")

            ok_text = SimpleNamespace(returncode=0, stdout="## 8. Plain text", stderr="")
            with patch("subprocess.run", return_value=ok_text):
                self.assertEqual(_call_agy("", "sys", "usr"), "## 8. Plain text")

            err_proc = SimpleNamespace(returncode=1, stdout="", stderr="not logged in")
            with patch("subprocess.run", return_value=err_proc):
                with self.assertRaises(ValueError):
                    _call_agy("gemini-4-carbon", "sys", "usr")

            empty_proc = SimpleNamespace(returncode=0, stdout="   ", stderr="")
            with patch("subprocess.run", return_value=empty_proc):
                with self.assertRaises(ValueError):
                    _call_agy("gemini-4-carbon", "sys", "usr")

    def test_monthly_auto_pipeline_schedule_and_dedup(self) -> None:
        hcm = timezone(timedelta(hours=7))
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            data_dir = root / "data"
            reports_dir = root / "reports"
            prompts_dir = root / "prompts"
            (data_dir / "tuning").mkdir(parents=True, exist_ok=True)
            reports_dir.mkdir(parents=True, exist_ok=True)
            prompts_dir.mkdir(parents=True, exist_ok=True)
            (reports_dir / "monthly_strategy_audit_latest.md").write_text("# BÁO CÁO", encoding="utf-8")
            (data_dir / "tuning" / "monthly_audit_summary.json").write_text('{"window_days": 30}', encoding="utf-8")

            not_day1 = datetime(2027, 1, 2, 10, 0, tzinfo=hcm)
            self.assertEqual(
                run_monthly_audit_pipeline_if_due(now_dt=not_day1, root_dir=root, data_dir=data_dir)["reason"],
                "not_due",
            )

            before_9am = datetime(2027, 1, 1, 8, 59, tzinfo=hcm)
            self.assertEqual(
                run_monthly_audit_pipeline_if_due(now_dt=before_9am, root_dir=root, data_dir=data_dir)["reason"],
                "not_due",
            )

            save_llm_settings(auto_monthly_cli=False, data_dir=data_dir)
            due_dt = datetime(2027, 1, 1, 9, 5, tzinfo=hcm)
            self.assertEqual(
                run_monthly_audit_pipeline_if_due(now_dt=due_dt, root_dir=root, data_dir=data_dir)["reason"],
                "auto_disabled",
            )

            save_llm_settings(auto_monthly_cli=True, data_dir=data_dir)
            with (
                patch(
                    "scripts.monthly_strategy_audit.run_and_save_audit_report",
                    autospec=True,
                    return_value={"ok": True},
                ) as agg_mock,
                patch("app.llm_audit._call_agy", return_value="## 8. Tự động tháng 01") as agy_mock,
            ):
                res_ok = run_monthly_audit_pipeline_if_due(now_dt=due_dt, root_dir=root, data_dir=data_dir)
                self.assertEqual(res_ok["status"], "ok")
                self.assertEqual(res_ok["month"], "2027_01")
                agg_mock.assert_called_once_with(days=30, root_dir=root)
                agy_mock.assert_called_once()

                res_dup = run_monthly_audit_pipeline_if_due(now_dt=due_dt, root_dir=root, data_dir=data_dir)
                self.assertEqual(res_dup["reason"], "already_ran")

    def test_run_and_save_audit_report_respects_root_dir(self) -> None:
        from scripts import monthly_strategy_audit as msa

        sample_summary = {
            "window_days": 30,
            "flags": ["FLAG_A"],
            "promotion_candidates": [],
            "demotion_alerts": [],
            "creeping_sl_alerts": [],
        }
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp).resolve()
            with (
                patch.object(
                    msa,
                    "generate_audit_report",
                    autospec=True,
                    return_value=("# BÁO CÁO TEST", sample_summary),
                ) as gen_mock,
                patch.object(
                    msa,
                    "update_routine_context_state",
                    autospec=True,
                    return_value={"ok": True},
                ) as state_mock,
            ):
                res = msa.run_and_save_audit_report(days=30, root_dir=root)

            gen_mock.assert_called_once_with(days=30, root_dir=root, live_db_path=None)
            state_mock.assert_called_once()
            self.assertEqual(state_mock.call_args.kwargs["root_dir"], root)
            self.assertEqual(state_mock.call_args.kwargs["live_db_path"], None)
            self.assertEqual(res["latest_path"], root / "reports" / "monthly_strategy_audit_latest.md")
            self.assertEqual(res["summary_path"], root / "data" / "tuning" / "monthly_audit_summary.json")
            self.assertTrue(res["dated_path"].exists())
            self.assertEqual(res["latest_path"].read_text(encoding="utf-8"), "# BÁO CÁO TEST")
            self.assertEqual(
                json.loads(res["summary_path"].read_text(encoding="utf-8"))["window_days"],
                30,
            )

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp).resolve()
            reports_dir = root / "reports_default"
            tuning_dir = root / "tuning_default"
            summary_json = tuning_dir / "monthly_audit_summary.json"
            with (
                patch.object(msa, "REPORTS_DIR", reports_dir),
                patch.object(msa, "TUNING_DIR", tuning_dir),
                patch.object(msa, "MONTHLY_SUMMARY_JSON", summary_json),
                patch.object(
                    msa,
                    "generate_audit_report",
                    autospec=True,
                    return_value=("# DEFAULT", sample_summary),
                ) as gen_mock,
                patch.object(
                    msa,
                    "update_routine_context_state",
                    autospec=True,
                    return_value={"ok": True},
                ) as state_mock,
            ):
                res_default = msa.run_and_save_audit_report(days=14)

            gen_mock.assert_called_once_with(days=14, root_dir=None, live_db_path=None)
            self.assertIsNone(state_mock.call_args.kwargs["root_dir"])
            self.assertEqual(res_default["latest_path"], reports_dir / "monthly_strategy_audit_latest.md")
            self.assertEqual(res_default["summary_path"], summary_json)
            self.assertTrue(summary_json.exists())

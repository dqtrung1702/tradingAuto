from __future__ import annotations

from datetime import datetime, timedelta, timezone
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from fastapi.testclient import TestClient

from app.llm_audit import (
    _DAILY_AUTO_ATTEMPTS,
    run_daily_audit_pipeline_if_due,
    run_llm_daily_analysis,
    run_monthly_audit_pipeline_if_due,
    save_llm_settings,
)
from app.main import app


class TestDailyAuditAi(unittest.TestCase):
    def test_missing_daily_sources_fails_closed(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            data_dir = root / "data"
            data_dir.mkdir(parents=True)
            res = run_llm_daily_analysis(root_dir=root, data_dir=data_dir)
            self.assertEqual(res["status"], "error")
            self.assertFalse((root / "reports" / "daily_ai_review_latest.md").exists())

    def test_runs_agy_writes_latest_and_appends_journal(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            data_dir = root / "data"
            reports_dir = root / "reports"
            prompts_dir = root / "prompts"
            (data_dir / "tuning").mkdir(parents=True)
            (data_dir / "agent_bus").mkdir(parents=True)
            reports_dir.mkdir(parents=True)
            prompts_dir.mkdir(parents=True)

            (prompts_dir / "daily_ops_and_tuning.md").write_text("# Daily prompt", encoding="utf-8")
            (reports_dir / "parity_drift_latest.md").write_text("status=PASS", encoding="utf-8")
            (reports_dir / "daily_flow_promotion_latest.md").write_text("PROMOTE=NONE", encoding="utf-8")
            (data_dir / "agent_bus" / "digest.md").write_text("attention=0", encoding="utf-8")
            (data_dir / "tuning" / "recommendations.json").write_text('{"apply": []}', encoding="utf-8")
            (reports_dir / "tuning_journal.md").write_text("## Old Entry\n- prev", encoding="utf-8")

            with patch("app.llm_audit._call_agy", return_value="## 2026-12-30 23:55 (GMT+7) — AI\n- OK") as mock_agy:
                res = run_llm_daily_analysis(root_dir=root, data_dir=data_dir)

            self.assertEqual(res["status"], "ok")
            mock_agy.assert_called_once()
            latest_text = (reports_dir / "daily_ai_review_latest.md").read_text(encoding="utf-8")
            journal_text = (reports_dir / "tuning_journal.md").read_text(encoding="utf-8")
            self.assertIn("AI", latest_text)
            self.assertIn("## Old Entry", journal_text)
            self.assertIn("## 2026-12-30 23:55 (GMT+7) — AI", journal_text)

    def test_api_daily_audit_run_ai_returns_markdown(self) -> None:
        client = TestClient(app)
        fake_res = {
            "status": "ok",
            "provider": "agy",
            "model": "gemini-4-carbon",
            "message": "ok",
            "markdown": "## Daily AI\n- PASS",
        }
        with patch("app.llm_audit.run_llm_daily_analysis", return_value=fake_res):
            resp = client.post("/api/daily-audit/run-ai")
        self.assertEqual(resp.status_code, 200)
        body = resp.json()
        self.assertEqual(body["status"], "ok")
        self.assertEqual(body["markdown"], "## Daily AI\n- PASS")

    def test_api_daily_audit_run_cli_failure_stops_before_ai(self) -> None:
        client = TestClient(app)
        with (
            patch("scripts.run_daily_ops_cli.main", return_value=2),
            patch("app.llm_audit.run_llm_daily_analysis") as mock_ai,
        ):
            resp = client.post("/api/daily-audit/run-ai?run_cli=true")
        self.assertEqual(resp.status_code, 200)
        self.assertEqual(resp.json()["status"], "error")
        mock_ai.assert_not_called()

    def test_monthly_template_contains_daily_ai_button(self) -> None:
        tpl = Path("app/templates/monthly_audit.html").read_text(encoding="utf-8")
        js = Path("app/static/js/monthly_audit.js").read_text(encoding="utf-8")
        self.assertIn('id="maRunDailyAiBtn"', tpl)
        self.assertIn('id="maDailyAiCard"', tpl)
        self.assertIn("/api/daily-audit/run-ai", js)

    def test_run_llm_daily_analysis_reads_digest_latest_json(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            data_dir = root / "data"
            (data_dir / "agent_bus").mkdir(parents=True)
            (data_dir / "agent_bus" / "digest_latest.json").write_text('{"attention": []}', encoding="utf-8")
            with patch("app.llm_audit._call_agy", return_value="## Daily AI\n- OK") as mock_agy:
                res = run_llm_daily_analysis(root_dir=root, data_dir=data_dir)
            self.assertEqual(res["status"], "ok")
            self.assertIn("attention", mock_agy.call_args.args[2])

    def test_run_daily_audit_pipeline_if_due_window_retry_and_idempotency(self) -> None:
        hcm = timezone(timedelta(hours=7))
        _DAILY_AUTO_ATTEMPTS.clear()
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            data_dir = root / "data"
            (data_dir / "agent_bus").mkdir(parents=True)
            (data_dir / "agent_bus" / "digest_latest.json").write_text('{"ok": true}', encoding="utf-8")

            self.assertEqual(
                run_daily_audit_pipeline_if_due(
                    now_dt=datetime(2027, 1, 1, 4, 4, tzinfo=hcm),
                    root_dir=root,
                    data_dir=data_dir,
                )["reason"],
                "not_due",
            )
            self.assertEqual(
                run_daily_audit_pipeline_if_due(
                    now_dt=datetime(2027, 1, 1, 7, 0, tzinfo=hcm),
                    root_dir=root,
                    data_dir=data_dir,
                )["reason"],
                "not_due",
            )

            save_llm_settings(auto_daily_cli=False, data_dir=data_dir)
            due_dt = datetime(2027, 1, 1, 4, 5, tzinfo=hcm)
            self.assertEqual(
                run_daily_audit_pipeline_if_due(now_dt=due_dt, root_dir=root, data_dir=data_dir)["reason"],
                "auto_disabled",
            )

            save_llm_settings(auto_daily_cli=True, data_dir=data_dir)
            with (
                patch("scripts.run_daily_ops_cli.main", return_value=1) as cli_fail,
                patch("app.llm_audit._call_agy") as agy_mock,
            ):
                err_1 = run_daily_audit_pipeline_if_due(
                    now_dt=due_dt,
                    root_dir=root,
                    data_dir=data_dir,
                    max_attempts_per_day=2,
                )
                err_2 = run_daily_audit_pipeline_if_due(
                    now_dt=due_dt,
                    root_dir=root,
                    data_dir=data_dir,
                    max_attempts_per_day=2,
                )
                cap_res = run_daily_audit_pipeline_if_due(
                    now_dt=due_dt,
                    root_dir=root,
                    data_dir=data_dir,
                    max_attempts_per_day=2,
                )
                self.assertEqual(err_1["status"], "error")
                self.assertEqual(err_2["status"], "error")
                self.assertEqual(cap_res["reason"], "max_attempts_reached")
                self.assertEqual(cli_fail.call_count, 2)
                agy_mock.assert_not_called()

            next_day = datetime(2027, 1, 2, 4, 10, tzinfo=hcm)
            with (
                patch("scripts.run_daily_ops_cli.main", return_value=0) as cli_ok,
                patch("app.llm_audit._call_agy", return_value="## Daily AI\n- OK") as agy_ok,
            ):
                ok_res = run_daily_audit_pipeline_if_due(now_dt=next_day, root_dir=root, data_dir=data_dir)
                self.assertEqual(ok_res["status"], "ok")
                self.assertEqual(ok_res["date"], "2027-01-02")
                cli_ok.assert_called_once_with([])
                agy_ok.assert_called_once()

                dup_res = run_daily_audit_pipeline_if_due(now_dt=next_day, root_dir=root, data_dir=data_dir)
                self.assertEqual(dup_res["reason"], "already_ran")

    def test_monthly_due_starts_at_0905_and_rebuilds_agent_bus(self) -> None:
        hcm = timezone(timedelta(hours=7))
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            data_dir = root / "data"
            reports_dir = root / "reports"
            reports_dir.mkdir(parents=True)
            (reports_dir / "monthly_strategy_audit_latest.md").write_text("# Report", encoding="utf-8")

            self.assertEqual(
                run_monthly_audit_pipeline_if_due(
                    now_dt=datetime(2027, 1, 1, 9, 4, tzinfo=hcm),
                    root_dir=root,
                    data_dir=data_dir,
                )["reason"],
                "not_due",
            )
            with (
                patch("scripts.monthly_strategy_audit.run_and_save_audit_report", return_value={"ok": True}),
                patch("tools.agent_bus.build", return_value={}) as bus_mock,
                patch("app.llm_audit._call_agy", return_value="## 8. AI"),
            ):
                res = run_monthly_audit_pipeline_if_due(
                    now_dt=datetime(2027, 1, 1, 9, 5, tzinfo=hcm),
                    root_dir=root,
                    data_dir=data_dir,
                )
            self.assertEqual(res["status"], "ok")
            bus_mock.assert_called_once_with(root=root, route=False, write=True)

    def test_api_llm_config_supports_auto_daily_cli(self) -> None:
        client = TestClient(app)
        with tempfile.TemporaryDirectory() as td:
            data_dir = Path(td)
            with patch("app.llm_audit.save_llm_settings", wraps=lambda **kw: save_llm_settings(**kw, data_dir=data_dir)):
                bad = client.post("/api/monthly-audit/llm-config", json={"auto_daily_cli": "yes"})
                self.assertEqual(bad.status_code, 400)
                ok = client.post("/api/monthly-audit/llm-config", json={"auto_daily_cli": False})
                self.assertEqual(ok.status_code, 200)
                self.assertIs(ok.json()["auto_daily_cli"], False)


if __name__ == "__main__":
    unittest.main()

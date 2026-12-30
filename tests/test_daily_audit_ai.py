from __future__ import annotations

import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from fastapi.testclient import TestClient

from app.llm_audit import run_llm_daily_analysis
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


if __name__ == "__main__":
    unittest.main()

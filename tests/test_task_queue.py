from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from tools import task_queue as tq


def _make_sample_state() -> dict:
    return {
        "schema_version": 1,
        "plan_file": "docs/PLAN.md",
        "updated_at_utc": "2026-12-16T00:00:00+00:00",
        "tasks": [
            {
                "id": "S1",
                "plan_section": "SESSION 1",
                "title": "Base Core",
                "status": "PENDING",
                "depends_on": [],
                "required_files": ["pkg/__init__.py", "pkg/core.py", "cfg/app.json", "tests/test_s1.py"],
                "python_scan_dirs": ["pkg"],
                "test_targets": ["tests/test_s1.py"],
                "claimed_by": None,
                "claimed_at_utc": None,
                "completed_at_utc": None,
                "note": None,
                "last_verification": None,
            },
            {
                "id": "S2",
                "plan_section": "SESSION 2",
                "title": "Branch A",
                "status": "PENDING",
                "depends_on": ["S1"],
                "required_files": ["pkg/a.py", "tests/test_s2.py"],
                "python_scan_dirs": [],
                "test_targets": ["tests/test_s2.py"],
                "claimed_by": None,
                "claimed_at_utc": None,
                "completed_at_utc": None,
                "note": None,
                "last_verification": None,
            },
            {
                "id": "S3",
                "plan_section": "SESSION 3",
                "title": "Branch B",
                "status": "PENDING",
                "depends_on": ["S1"],
                "required_files": ["pkg/b.py", "tests/test_s3.py"],
                "python_scan_dirs": [],
                "test_targets": ["tests/test_s3.py"],
                "claimed_by": None,
                "claimed_at_utc": None,
                "completed_at_utc": None,
                "note": None,
                "last_verification": None,
            },
            {
                "id": "S4",
                "plan_section": "SESSION 4",
                "title": "Branch C",
                "status": "PENDING",
                "depends_on": ["S1"],
                "required_files": ["pkg/c.py", "tests/test_s4.py"],
                "python_scan_dirs": [],
                "test_targets": ["tests/test_s4.py"],
                "claimed_by": None,
                "claimed_at_utc": None,
                "completed_at_utc": None,
                "note": None,
                "last_verification": None,
            },
            {
                "id": "S5",
                "plan_section": "SESSION 5",
                "title": "Final Merge",
                "status": "PENDING",
                "depends_on": ["S2", "S3", "S4"],
                "required_files": ["pkg/final.py", "tests/test_s5.py"],
                "python_scan_dirs": ["pkg"],
                "test_targets": ["discover"],
                "claimed_by": None,
                "claimed_at_utc": None,
                "completed_at_utc": None,
                "note": None,
                "last_verification": None,
            },
        ],
    }


def _write_clean_test(path: Path, pass_test: bool = True) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    val = "True" if pass_test else "False"
    path.write_text(
        f"import unittest\n\n\nclass SampleTest(unittest.TestCase):\n    def test_ok(self) -> None:\n        self.assertTrue({val})\n",
        encoding="utf-8",
    )


class TaskQueueUnitTests(unittest.TestCase):
    def _setup_workspace(self, tmp_dir: str) -> tuple[Path, Path, Path]:
        root = Path(tmp_dir)
        state_p = root / "docs" / "state.json"
        plan_p = root / "docs" / "PLAN.md"
        state_p.parent.mkdir(parents=True, exist_ok=True)
        state_p.write_text(json.dumps(_make_sample_state(), indent=2), encoding="utf-8")
        plan_p.write_text(f"# Plan\n\n{tq.MARKER_START}\nold\n{tq.MARKER_END}\n", encoding="utf-8")
        return root, state_p, plan_p

    def _run_cli(self, root: Path, state_p: Path, plan_p: Path, *extra: str) -> subprocess.CompletedProcess[str]:
        cmd = [
            sys.executable,
            str(ROOT / "tools" / "task_queue.py"),
            "--root-dir",
            str(root),
            "--state-file",
            str(state_p),
            "--plan-file",
            str(plan_p),
            *extra,
        ]
        return subprocess.run(cmd, cwd=str(root), capture_output=True, text=True, timeout=60)

    def test_dag_claim_verification_gates_and_markdown_sync(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root, state_p, plan_p = self._setup_workspace(td)

            r_unclaimed = self._run_cli(root, state_p, plan_p, "complete", "--task", "S1")
            self.assertEqual(r_unclaimed.returncode, 1)

            r_dep_block = self._run_cli(root, state_p, plan_p, "claim", "--task", "S2", "--agent", "model-x")
            self.assertEqual(r_dep_block.returncode, 3)

            r_c1 = self._run_cli(root, state_p, plan_p, "claim", "--agent", "claude-opus")
            self.assertEqual(r_c1.returncode, 0)
            c1_json = json.loads(r_c1.stdout)
            self.assertEqual(c1_json["task_id"], "S1")
            self.assertIn("[-] **S1 (SESSION 1):**", plan_p.read_text(encoding="utf-8"))

            r_blocked = self._run_cli(root, state_p, plan_p, "claim", "--agent", "gemini-carbon")
            self.assertEqual(r_blocked.returncode, 3)
            self.assertEqual(json.loads(r_blocked.stdout)["status"], "BLOCKED_BY_IN_PROGRESS")

            r_wrong_agent = self._run_cli(root, state_p, plan_p, "complete", "--task", "S1", "--agent", "other-model")
            self.assertEqual(r_wrong_agent.returncode, 1)

            r_missing = self._run_cli(root, state_p, plan_p, "complete", "--task", "S1")
            self.assertEqual(r_missing.returncode, 1)
            self.assertEqual(json.loads(r_missing.stderr)["detail"]["stage"], "required_files")

            (root / "pkg").mkdir(parents=True, exist_ok=True)
            (root / "pkg" / "__init__.py").write_text("", encoding="utf-8")
            (root / "pkg" / "core.py").write_text("X = '### hash inside string is valid ###'\n", encoding="utf-8")
            (root / "cfg").mkdir(parents=True, exist_ok=True)
            (root / "cfg" / "app.json").write_text("{bad json", encoding="utf-8")
            _write_clean_test(root / "tests" / "test_s1.py", pass_test=True)

            r_bad_json = self._run_cli(root, state_p, plan_p, "complete", "--task", "S1")
            self.assertEqual(r_bad_json.returncode, 1)
            self.assertEqual(json.loads(r_bad_json.stderr)["detail"]["stage"], "json_syntax")

            (root / "cfg" / "app.json").write_text('{"ok": true}', encoding="utf-8")
            (root / "pkg" / "core.py").write_text("X = 1  # forbidden inline comment\n", encoding="utf-8")
            r_comment = self._run_cli(root, state_p, plan_p, "complete", "--task", "S1")
            self.assertEqual(r_comment.returncode, 1)
            self.assertEqual(json.loads(r_comment.stderr)["detail"]["stage"], "agents_md_no_comments")

            (root / "pkg" / "core.py").write_text('def f() -> int:\n    """Forbidden docstring."""\n    return 1\n', encoding="utf-8")
            r_doc = self._run_cli(root, state_p, plan_p, "complete", "--task", "S1")
            self.assertEqual(r_doc.returncode, 1)
            self.assertEqual(json.loads(r_doc.stderr)["detail"]["stage"], "agents_md_no_comments")

            (root / "pkg" / "core.py").write_text(
                'SQL_QUERY = """\nSELECT 1\n"""\nHEADER = "### NOT A COMMENT ###"\n',
                encoding="utf-8",
            )
            _write_clean_test(root / "tests" / "test_s1.py", pass_test=False)
            r_fail_ut = self._run_cli(root, state_p, plan_p, "complete", "--task", "S1")
            self.assertEqual(r_fail_ut.returncode, 1)
            self.assertEqual(json.loads(r_fail_ut.stderr)["detail"]["stage"], "unit_tests")

            (root / "tests" / "test_s1.py").write_text("import unittest\n", encoding="utf-8")
            r_zero_ut = self._run_cli(root, state_p, plan_p, "complete", "--task", "S1")
            self.assertEqual(r_zero_ut.returncode, 1)
            self.assertEqual(json.loads(r_zero_ut.stderr)["detail"]["tests_ran"], 0)

            _write_clean_test(root / "tests" / "test_s1.py", pass_test=True)
            r_ok = self._run_cli(root, state_p, plan_p, "complete", "--task", "S1", "--note", "Core ready")
            self.assertEqual(r_ok.returncode, 0, r_ok.stderr)
            done_payload = json.loads(r_ok.stdout)
            self.assertEqual(done_payload["status"], "COMPLETED")
            self.assertEqual(done_payload["unlocked_next_tasks"], ["S2", "S3", "S4"])
            md_txt = plan_p.read_text(encoding="utf-8")
            self.assertIn("[x] **S1 (SESSION 1):**", md_txt)
            self.assertIn("Core ready", md_txt)

    def test_concurrent_claims_never_assign_duplicate_tasks_and_reclaim_works(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root, state_p, plan_p = self._setup_workspace(td)
            st = json.loads(state_p.read_text(encoding="utf-8"))
            st["tasks"][0]["status"] = "DONE"
            st["tasks"][0]["completed_at_utc"] = "2026-12-16T01:00:00+00:00"
            state_p.write_text(json.dumps(st, indent=2), encoding="utf-8")

            def _worker(idx: int) -> tuple[int, dict]:
                res = self._run_cli(root, state_p, plan_p, "claim", "--agent", f"worker-{idx}")
                return res.returncode, json.loads(res.stdout)

            with ThreadPoolExecutor(max_workers=6) as pool:
                results = list(pool.map(_worker, range(6)))

            claimed = [payload["task_id"] for code, payload in results if code == 0 and payload.get("status") == "CLAIMED"]
            blocked = [code for code, _ in results if code == 3]
            self.assertEqual(sorted(claimed), ["S2", "S3", "S4"])
            self.assertEqual(len(blocked), 3)

            r_refuse_done = self._run_cli(root, state_p, plan_p, "reclaim", "--task", "S1")
            self.assertEqual(r_refuse_done.returncode, 1)

            st_after = json.loads(state_p.read_text(encoding="utf-8"))
            old_iso = (datetime.now(timezone.utc) - timedelta(minutes=180)).replace(microsecond=0).isoformat()
            for t in st_after["tasks"]:
                if t["id"] == "S3":
                    t["claimed_at_utc"] = old_iso
            state_p.write_text(json.dumps(st_after, indent=2), encoding="utf-8")

            r_stale_claim = self._run_cli(
                root, state_p, plan_p, "claim", "--agent", "rescue-model", "--reclaim-stale-minutes", "90"
            )
            self.assertEqual(r_stale_claim.returncode, 0)
            rescued = json.loads(r_stale_claim.stdout)
            self.assertEqual(rescued["task_id"], "S3")
            self.assertEqual(rescued["reclaimed_stale"], ["S3"])

            for tid, mod in (("S2", "a.py"), ("S3", "b.py"), ("S4", "c.py")):
                (root / "pkg" / mod).parent.mkdir(parents=True, exist_ok=True)
                (root / "pkg" / mod).write_text("VAL = 42\n", encoding="utf-8")
                _write_clean_test(root / "tests" / f"test_{tid.lower()}.py", pass_test=True)
                rc = self._run_cli(root, state_p, plan_p, "complete", "--task", tid, "--force")
                self.assertEqual(rc.returncode, 0, rc.stderr)

            r_c5 = self._run_cli(root, state_p, plan_p, "claim", "--agent", "final-model")
            self.assertEqual(r_c5.returncode, 0)
            self.assertEqual(json.loads(r_c5.stdout)["task_id"], "S5")

            (root / "pkg" / "__init__.py").write_text("", encoding="utf-8")
            (root / "pkg" / "final.py").write_text("DONE_FLAG = True\n", encoding="utf-8")
            _write_clean_test(root / "tests" / "test_s5.py", pass_test=True)
            r_done5 = self._run_cli(root, state_p, plan_p, "complete", "--task", "S5")
            self.assertEqual(r_done5.returncode, 0, r_done5.stderr)

            r_all = self._run_cli(root, state_p, plan_p, "claim", "--agent", "late-model")
            self.assertEqual(r_all.returncode, 0)
            self.assertEqual(json.loads(r_all.stdout)["status"], "ALL_DONE")

    def test_repo_task_queue_and_initial_ledger_are_clean_and_valid(self) -> None:
        self.assertEqual(tq.scan_python_no_comments_or_docstrings(ROOT / "tools" / "task_queue.py"), [])
        self.assertEqual(tq.scan_python_no_comments_or_docstrings(Path(__file__).resolve()), [])
        real_state = json.loads((ROOT / "docs" / "harness_tasks_state.json").read_text(encoding="utf-8"))
        ids = [t["id"] for t in real_state["tasks"]]
        self.assertEqual(ids, ["S1", "S2", "S3", "S4", "S5"])
        for t in real_state["tasks"]:
            self.assertIn(t["status"], ("PENDING", "IN_PROGRESS", "DONE"))


if __name__ == "__main__":
    unittest.main()

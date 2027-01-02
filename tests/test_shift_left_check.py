from __future__ import annotations

import io
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from contextlib import redirect_stderr
from unittest.mock import patch

from scripts import shift_left_check

HASH = chr(35)
TQ = '"' * 3


class TestShiftLeftCheck(unittest.TestCase):
    def test_staged_no_python_files_returns_zero(self) -> None:
        with patch.object(shift_left_check, "_staged_python_files", return_value=[]):
            rc = shift_left_check.main(["--staged"])
        self.assertEqual(rc, 0)

    def test_staged_runs_baseline_and_strict_checks(self) -> None:
        calls: list[list[str]] = []

        def fake_run(cmd: list[str]) -> int:
            calls.append(cmd)
            return 0

        with (
            patch.object(shift_left_check, "_staged_python_files", return_value=["app/main.py"]),
            patch.object(shift_left_check, "_run", side_effect=fake_run),
        ):
            rc = shift_left_check.main(["--staged"])

        self.assertEqual(rc, 0)
        self.assertEqual(len(calls), 2)
        self.assertIn("app/main.py", calls[0])
        self.assertIn("--extend-select", calls[1])

    def test_staged_stops_if_baseline_fails(self) -> None:
        calls: list[list[str]] = []

        def fake_run(cmd: list[str]) -> int:
            calls.append(cmd)
            return 1

        with (
            patch.object(shift_left_check, "_staged_python_files", return_value=["app/main.py"]),
            patch.object(shift_left_check, "_run", side_effect=fake_run),
        ):
            rc = shift_left_check.main(["--staged"])

        self.assertEqual(rc, 1)
        self.assertEqual(len(calls), 1)

    def test_quick_runs_lint_only(self) -> None:
        calls: list[list[str]] = []

        def fake_run(cmd: list[str]) -> int:
            calls.append(cmd)
            return 0

        with patch.object(shift_left_check, "_run", side_effect=fake_run):
            rc = shift_left_check.main(["--quick"])

        self.assertEqual(rc, 0)
        self.assertEqual(len(calls), 1)
        self.assertIn("check", calls[0])

    def test_staged_python_files_filters_non_py_and_scratch(self) -> None:
        proc = subprocess.CompletedProcess(
            args=[],
            returncode=0,
            stdout="app/main.py\nscratch/tmp.py\nREADME.md\nscripts/shift_left_check.py\n",
            stderr="",
        )
        with patch.object(subprocess, "run", return_value=proc):
            files = shift_left_check._staged_python_files()
        self.assertEqual(files, ["app/main.py", "scripts/shift_left_check.py"])

    def test_resolve_python_returns_executable(self) -> None:
        resolved = shift_left_check._resolve_python()
        self.assertTrue(resolved == sys.executable or resolved.endswith("python.exe"))

    def test_no_comments_flag_allows_clean_and_blocks_comments_or_docstrings(self) -> None:
        with tempfile.TemporaryDirectory() as tmp_dir:
            root = Path(tmp_dir)
            clean_py = root / "clean.py"
            clean_py.write_text("def add(a: int, b: int) -> int:\n    return a + b\n", encoding="utf-8")
            self.assertEqual(shift_left_check.main(["--no-comments", str(clean_py)]), 0)

            comment_py = root / "with_comment.py"
            comment_py.write_text(f"x = 1  {HASH} bad\n", encoding="utf-8")
            err_buf = io.StringIO()
            with redirect_stderr(err_buf):
                rc_comment = shift_left_check.main(["--no-comments", str(comment_py)])
            self.assertEqual(rc_comment, 1)
            self.assertIn("with_comment.py", err_buf.getvalue())

            doc_py = root / "with_doc.py"
            doc_py.write_text(f"def fn() -> int:\n    {TQ}bad doc{TQ}\n    return 1\n", encoding="utf-8")
            err_buf2 = io.StringIO()
            with redirect_stderr(err_buf2):
                rc_doc = shift_left_check.main(["--no-comments", str(doc_py)])
            self.assertEqual(rc_doc, 1)
            self.assertIn("with_doc.py", err_buf2.getvalue())

    def test_staged_comment_guard_handles_modified_new_and_copied_files(self) -> None:
        blobs = {
            ":app/existing_ok.py": f"{HASH} legacy\nx = 2\n",
            "HEAD:app/existing_ok.py": f"{HASH} legacy\nx = 1\n",
            ":app/existing_bad.py": f"{HASH} legacy\nx = 2  {HASH} added\n",
            "HEAD:app/existing_bad.py": f"{HASH} legacy\nx = 1\n",
            ":app/new_clean.py": "y = 10\n",
            ":app/new_bad.py": f"{TQ}module doc{TQ}\ny = 10\n",
            ":app/configs/copied_ok.py": f"{HASH} old source comment\nz = 3\n",
            "HEAD:app/copied_src.py": f"{HASH} old source comment\nz = 1\n",
            ":app/configs/copied_bad.py": f"{HASH} old source comment\nz = 3  {HASH} extra\n",
        }

        def fake_show(spec: str, root: Path = shift_left_check.ROOT) -> str | None:
            return blobs.get(spec)

        copy_map = {
            "app/configs/copied_ok.py": "app/copied_src.py",
            "app/configs/copied_bad.py": "app/copied_src.py",
        }

        with (
            patch.object(shift_left_check, "_git_show_blob", side_effect=fake_show),
            patch.object(shift_left_check, "_staged_copy_sources", return_value=copy_map),
        ):
            ok_list = shift_left_check._check_staged_comment_guard(
                ["app/existing_ok.py", "app/new_clean.py", "app/configs/copied_ok.py"]
            )
            self.assertEqual(ok_list, [])

            bad_list = shift_left_check._check_staged_comment_guard(
                ["app/existing_bad.py", "app/new_bad.py", "app/configs/copied_bad.py"]
            )
            self.assertEqual(bad_list, ["app/existing_bad.py", "app/new_bad.py", "app/configs/copied_bad.py"])

        with (
            patch.object(shift_left_check, "_staged_python_files", return_value=["app/new_bad.py"]),
            patch.object(shift_left_check, "_run", return_value=0),
            patch.object(shift_left_check, "_git_show_blob", side_effect=fake_show),
            patch.object(shift_left_check, "_staged_copy_sources", return_value={}),
            redirect_stderr(io.StringIO()),
        ):
            self.assertEqual(shift_left_check.main(["--staged"]), 1)


if __name__ == "__main__":
    unittest.main()

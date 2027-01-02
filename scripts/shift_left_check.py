from __future__ import annotations

import argparse
from pathlib import Path
import subprocess
import sys

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from tools.agent_hooks import (
    extract_ast_docstrings,
    extract_comment_tokens,
    extract_standalone_triple_docstrings,
)

DEFAULT_TARGETS = ["app", "scripts", "tools", "tests"]
STRICT_NEW_RULES = "F401,F841,F811,B023"


def _resolve_python() -> str:
    venv_py = ROOT / ".venv" / "Scripts" / "python.exe"
    if venv_py.exists():
        return str(venv_py)
    return sys.executable


def _resolve_ruff() -> list[str]:
    venv_ruff = ROOT / ".venv" / "Scripts" / "ruff.exe"
    if venv_ruff.exists():
        return [str(venv_ruff)]
    return [_resolve_python(), "-m", "ruff"]


def _run(cmd: list[str]) -> int:
    print(f"[shift-left] $ {' '.join(cmd)}")
    proc = subprocess.run(cmd, cwd=ROOT)
    return proc.returncode


def _staged_python_files() -> list[str] | None:
    try:
        proc = subprocess.run(
            ["git", "diff", "--cached", "--name-only", "--diff-filter=ACMR"],
            cwd=ROOT,
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
        )
    except OSError:
        return None
    if proc.returncode != 0:
        return None
    files: list[str] = []
    for line in proc.stdout.splitlines():
        path = line.strip().replace("\\", "/")
        if not path.endswith(".py"):
            continue
        if any(path.startswith(prefix) for prefix in ("app/", "scripts/", "tools/", "tests/")):
            if (ROOT / path).exists():
                files.append(path)
    return files


def _git_show_blob(spec: str, root: Path = ROOT) -> str | None:
    proc = subprocess.run(
        ["git", "show", spec],
        cwd=root,
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="replace",
    )
    if proc.returncode != 0:
        return None
    return proc.stdout


def _has_added_comments_or_docstrings(new_src: str, base_src: str) -> bool:
    if extract_comment_tokens(new_src) - extract_comment_tokens(base_src):
        return True
    _, new_docs = extract_ast_docstrings(new_src, include_module=True)
    _, base_docs = extract_ast_docstrings(base_src, include_module=True)
    if new_docs - base_docs:
        return True
    if extract_standalone_triple_docstrings(new_src) - extract_standalone_triple_docstrings(base_src):
        return True
    return False


def find_missing_files(files: list[str], root: Path = ROOT) -> list[str]:
    missing: list[str] = []
    for raw in files:
        norm = raw.strip().replace("\\", "/")
        if not norm:
            continue
        target = Path(norm) if Path(norm).is_absolute() else (root / norm)
        if not target.exists() or not target.is_file():
            missing.append(norm)
    return missing


def check_files_zero_comments(files: list[str], root: Path = ROOT) -> list[str]:
    violations: list[str] = []
    for raw in files:
        norm = raw.strip().replace("\\", "/")
        if not norm.endswith(".py"):
            continue
        target = Path(norm) if Path(norm).is_absolute() else (root / norm)
        if not target.exists() or not target.is_file():
            continue
        src = target.read_text(encoding="utf-8", errors="replace")
        if _has_added_comments_or_docstrings(src, ""):
            violations.append(norm)
    return violations


def _staged_copy_sources(root: Path = ROOT) -> dict[str, str]:
    proc = subprocess.run(
        ["git", "diff", "--cached", "--name-status", "-C20"],
        cwd=root,
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="replace",
    )
    if proc.returncode != 0:
        return {}
    mapping: dict[str, str] = {}
    for line in proc.stdout.splitlines():
        parts = line.strip().split("\t")
        if len(parts) == 3 and (parts[0].startswith("C") or parts[0].startswith("R")):
            src_rel = parts[1].strip().replace("\\", "/")
            dst_rel = parts[2].strip().replace("\\", "/")
            if src_rel and dst_rel:
                mapping[dst_rel] = src_rel
    return mapping


def _check_staged_comment_guard(staged_files: list[str], root: Path = ROOT) -> list[str]:
    violations: list[str] = []
    copy_map: dict[str, str] | None = None
    for rel in staged_files:
        norm = rel.strip().replace("\\", "/")
        if not norm.endswith(".py"):
            continue
        staged_src = _git_show_blob(f":{norm}", root=root)
        if staged_src is None:
            continue
        head_src = _git_show_blob(f"HEAD:{norm}", root=root)
        if head_src is None:
            if copy_map is None:
                copy_map = _staged_copy_sources(root=root)
            src_rel = copy_map.get(norm)
            head_src = (_git_show_blob(f"HEAD:{src_rel}", root=root) if src_rel else None) or ""
        if _has_added_comments_or_docstrings(staged_src, head_src):
            violations.append(norm)
    return violations


def main(argv: list[str] | None = None) -> int:
    for _stream in (sys.stdout, sys.stderr):
        if hasattr(_stream, "reconfigure"):
            try:
                _stream.reconfigure(encoding="utf-8", errors="replace")
            except Exception:
                pass
    parser = argparse.ArgumentParser(description="Shift-Left lint and test gate")
    parser.add_argument("--staged", action="store_true", help="Check staged Python files before commit")
    parser.add_argument("--quick", action="store_true", help="Run lint checks only without full test suite")
    parser.add_argument(
        "--no-comments",
        nargs="+",
        default=None,
        metavar="FILE",
        help="Enforce strict zero comments and zero docstrings on specified Python files",
    )
    args = parser.parse_args(argv)

    ruff_cmd = _resolve_ruff()
    py_exe = _resolve_python()

    if args.no_comments is not None:
        missing_files = find_missing_files(list(args.no_comments))
        if missing_files:
            print(
                f"[shift-left] --no-comments target file(s) not found: {', '.join(missing_files)}",
                file=sys.stderr,
            )
            return 1
        bad_files = check_files_zero_comments(list(args.no_comments))
        if bad_files:
            print(
                f"[shift-left] AGENTS.md Section 1 violation (comments/docstrings found): {', '.join(bad_files)}",
                file=sys.stderr,
            )
            return 1
        return 0

    if args.staged:
        staged = _staged_python_files()
        if staged is None:
            print("[shift-left] Failed to read staged files from git (fail-closed).", file=sys.stderr)
            return 1
        if not staged:
            print("[shift-left] No staged Python files in app/scripts/tools/tests.")
            return 0
        rc = _run([*ruff_cmd, "check", *staged])
        if rc != 0:
            return rc
        rc = _run([*ruff_cmd, "check", "--extend-select", STRICT_NEW_RULES, *staged])
        if rc != 0:
            return rc
        bad_staged = _check_staged_comment_guard(staged)
        if bad_staged:
            print(
                f"[shift-left] AGENTS.md Section 1 violation (new comments/docstrings in staged files): {', '.join(bad_staged)}",
                file=sys.stderr,
            )
            return 1
        return 0

    rc = _run([*ruff_cmd, "check", *DEFAULT_TARGETS])
    if rc != 0:
        return rc

    if args.quick:
        return 0

    return _run([py_exe, "-m", "unittest", "discover", "-s", "tests", "-p", "test_*.py"])


if __name__ == "__main__":
    raise SystemExit(main())

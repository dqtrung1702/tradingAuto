from __future__ import annotations

import argparse
import ast
from datetime import datetime, timedelta, timezone
import io
import json
import os
from pathlib import Path
import random
import re
import socket
import subprocess
import sys
import time
import tokenize
from typing import Any

for _stream in (sys.stdout, sys.stderr):
    try:
        _stream.reconfigure(encoding="utf-8")
    except (AttributeError, ValueError):
        pass

DEFAULT_ROOT = Path(__file__).resolve().parents[1]
MARKER_START = "<!-- TASK_QUEUE_STATUS_START -->"
MARKER_END = "<!-- TASK_QUEUE_STATUS_END -->"


def _now_utc() -> datetime:
    return datetime.now(timezone.utc)


def _now_iso() -> str:
    return _now_utc().replace(microsecond=0).isoformat()


def _is_pid_alive(pid: int) -> bool:
    if pid <= 0:
        return False
    if os.name == "nt":
        try:
            import ctypes

            synchronize = 0x00100000
            process_query_limited = 0x1000
            handle = ctypes.windll.kernel32.OpenProcess(synchronize | process_query_limited, False, int(pid))
            if not handle:
                return False
            try:
                exit_code = ctypes.c_ulong(0)
                if ctypes.windll.kernel32.GetExitCodeProcess(handle, ctypes.byref(exit_code)):
                    return int(exit_code.value) == 259
                return True
            finally:
                ctypes.windll.kernel32.CloseHandle(handle)
        except Exception:
            return True
    try:
        os.kill(pid, 0)
        return True
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    except OSError:
        return False


def _unlink_with_retry(path: Path, retries: int = 12) -> None:
    for attempt in range(retries):
        try:
            path.unlink(missing_ok=True)
            return
        except FileNotFoundError:
            return
        except OSError:
            if attempt + 1 >= retries:
                return
            time.sleep(0.01 + random.uniform(0.0, 0.025))


def _replace_with_retry(src_path: Path, dst_path: Path, retries: int = 12) -> None:
    last_err: OSError | None = None
    for attempt in range(retries):
        try:
            os.replace(str(src_path), str(dst_path))
            return
        except OSError as exc:
            last_err = exc
            if attempt + 1 >= retries:
                break
            time.sleep(0.01 + random.uniform(0.0, 0.025))
    _unlink_with_retry(src_path, retries=3)
    if last_err is not None:
        raise last_err


class _AtomicFileLock:
    def __init__(self, lock_path: Path, timeout_sec: float = 30.0, stale_lock_sec: float = 60.0) -> None:
        self.lock_path = lock_path
        self.timeout_sec = max(0.01, float(timeout_sec))
        self.stale_lock_sec = max(0.5, float(stale_lock_sec))
        self._owner_token = f"{os.getpid()}:{time.time_ns()}"

    def _is_lock_stale_or_orphaned(self) -> bool:
        try:
            st = self.lock_path.stat()
        except OSError:
            return False
        age = time.time() - st.st_mtime
        if age > self.stale_lock_sec:
            return True
        if age >= 0.25:
            try:
                raw = self.lock_path.read_text(encoding="utf-8").strip()
                if raw.startswith("{"):
                    meta = json.loads(raw)
                    holder_pid = int(meta.get("pid", 0) or 0)
                else:
                    holder_pid = int(raw.split(":", 1)[0])
                if holder_pid > 0 and not _is_pid_alive(holder_pid):
                    return True
            except Exception:
                pass
        return False

    def __enter__(self) -> _AtomicFileLock:
        self.lock_path.parent.mkdir(parents=True, exist_ok=True)
        deadline = time.monotonic() + self.timeout_sec
        payload = json.dumps(
            {"pid": os.getpid(), "token": self._owner_token, "acquired_at_utc": _now_iso()},
            ensure_ascii=False,
        ).encode("utf-8")
        while True:
            try:
                fd = os.open(str(self.lock_path), os.O_CREAT | os.O_EXCL | os.O_WRONLY)
                try:
                    os.write(fd, payload)
                finally:
                    os.close(fd)
                return self
            except (FileExistsError, PermissionError):
                if self._is_lock_stale_or_orphaned():
                    _unlink_with_retry(self.lock_path, retries=4)
                    continue
                if time.monotonic() >= deadline:
                    raise TimeoutError(f"Timed out waiting for lock: {self.lock_path}")
                remaining = deadline - time.monotonic()
                sleep_s = min(max(0.005, remaining), 0.015 + random.uniform(0.0, 0.025))
                time.sleep(sleep_s)

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        _unlink_with_retry(self.lock_path, retries=12)


def _load_state(state_path: Path) -> dict[str, Any]:
    if not state_path.exists():
        raise FileNotFoundError(f"State file not found: {state_path}")
    return json.loads(state_path.read_text(encoding="utf-8"))


def _save_state_atomic(state_path: Path, payload: dict[str, Any]) -> None:
    payload["updated_at_utc"] = _now_iso()
    state_path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = state_path.with_name(f"{state_path.name}.tmp.{os.getpid()}.{time.time_ns()}")
    data = json.dumps(payload, ensure_ascii=False, indent=2) + "\n"
    tmp_path.write_text(data, encoding="utf-8")
    _replace_with_retry(tmp_path, state_path)


def _render_markdown_block(tasks: list[dict[str, Any]]) -> str:
    lines = [MARKER_START]
    for t in tasks:
        tid = t["id"]
        sec = t.get("plan_section", tid)
        title = t["title"]
        st = t["status"]
        if st == "DONE":
            box = "[x]"
            note = f" — {t['note']}" if t.get("note") else ""
            meta = f" *(completed `{t.get('completed_at_utc', '')}`{note})*"
        elif st == "IN_PROGRESS":
            box = "[-]"
            meta = f" *(claimed by `{t.get('claimed_by', '')}` at `{t.get('claimed_at_utc', '')}`)*"
        else:
            box = "[ ]"
            deps = t.get("depends_on") or []
            dep_txt = f" *(depends on: {', '.join(deps)})*" if deps else ""
            meta = dep_txt
        lines.append(f"- {box} **{tid} ({sec}):** {title} — `{st}`{meta}")
    lines.append(MARKER_END)
    return "\n".join(lines)


def _sync_plan_markdown(plan_path: Path, tasks: list[dict[str, Any]]) -> None:
    if not plan_path.exists():
        return
    content = plan_path.read_text(encoding="utf-8")
    block = _render_markdown_block(tasks)
    if MARKER_START in content and MARKER_END in content:
        i0 = content.index(MARKER_START)
        i1 = content.index(MARKER_END) + len(MARKER_END)
        updated = content[:i0] + block + content[i1:]
    else:
        updated = content.rstrip() + "\n\n" + block + "\n"
    tmp_path = plan_path.with_name(f"{plan_path.name}.tmp.{os.getpid()}.{time.time_ns()}")
    tmp_path.write_text(updated, encoding="utf-8")
    _replace_with_retry(tmp_path, plan_path)


def _is_eligible(task: dict[str, Any], by_id: dict[str, dict[str, Any]]) -> bool:
    if task["status"] != "PENDING":
        return False
    return all(by_id[dep]["status"] == "DONE" for dep in (task.get("depends_on") or []))


def scan_python_no_comments_or_docstrings(py_path: Path) -> list[str]:
    issues: list[str] = []
    src = py_path.read_text(encoding="utf-8")
    try:
        for tok in tokenize.generate_tokens(io.StringIO(src).readline):
            if tok.type == tokenize.COMMENT:
                issues.append(f"{py_path.as_posix()}:{tok.start[0]}: forbidden # comment")
    except tokenize.TokenError as exc:
        issues.append(f"{py_path.as_posix()}: tokenize error: {exc}")
        return issues

    try:
        tree = ast.parse(src, filename=str(py_path))
    except SyntaxError as exc:
        issues.append(f"{py_path.as_posix()}:{exc.lineno}: syntax error: {exc.msg}")
        return issues

    if ast.get_docstring(tree, clean=False) is not None:
        line_no = tree.body[0].lineno if tree.body else 1
        issues.append(f"{py_path.as_posix()}:{line_no}: forbidden module docstring")

    for node in ast.walk(tree):
        if isinstance(node, (ast.ClassDef, ast.FunctionDef, ast.AsyncFunctionDef)):
            if ast.get_docstring(node, clean=False) is not None:
                line_no = node.body[0].lineno if node.body else node.lineno
                issues.append(f"{py_path.as_posix()}:{line_no}: forbidden docstring in {node.name}")
    return issues


def _collect_verification_files(root_dir: Path, task: dict[str, Any]) -> tuple[list[str], list[Path], list[Path]]:
    missing: list[str] = []
    json_files: list[Path] = []
    py_files_map: dict[Path, None] = {}

    for rel in task.get("required_files") or []:
        p = (root_dir / rel).resolve()
        if not p.exists() or not p.is_file():
            missing.append(rel)
            continue
        if p.stat().st_size == 0 and p.name != "__init__.py":
            missing.append(rel)
            continue
        if p.suffix == ".json":
            json_files.append(p)
        elif p.suffix == ".py":
            py_files_map[p] = None

    for rel_dir in task.get("python_scan_dirs") or []:
        d = (root_dir / rel_dir).resolve()
        if d.exists() and d.is_dir():
            for py_p in sorted(d.rglob("*.py")):
                py_files_map[py_p.resolve()] = None

    return missing, json_files, list(py_files_map.keys())


def _verify_task_outputs(root_dir: Path, task: dict[str, Any], python_exe: str) -> tuple[bool, dict[str, Any]]:
    missing, json_files, py_files = _collect_verification_files(root_dir, task)
    if missing:
        return False, {"stage": "required_files", "errors": [f"Missing or empty required file: {m}" for m in missing]}

    json_errors: list[str] = []
    for jf in json_files:
        try:
            json.loads(jf.read_text(encoding="utf-8"))
        except Exception as exc:
            json_errors.append(f"{jf.relative_to(root_dir).as_posix()}: invalid JSON ({exc})")
    if json_errors:
        return False, {"stage": "json_syntax", "errors": json_errors}

    style_errors: list[str] = []
    baseline_limits = task.get("legacy_style_baseline") or {}
    for pf in py_files:
        rel_txt = pf.relative_to(root_dir).as_posix()
        file_issues = scan_python_no_comments_or_docstrings(pf)
        allowed_max = baseline_limits.get(rel_txt)
        if isinstance(allowed_max, int) and len(file_issues) <= allowed_max:
            continue
        for err in file_issues:
            style_errors.append(err.replace(pf.as_posix(), rel_txt))
    if style_errors:
        return False, {"stage": "agents_md_no_comments", "errors": style_errors}

    targets = task.get("test_targets") or []
    if targets == ["discover"]:
        cmd = [python_exe, "-m", "unittest", "discover", "-s", "tests", "-p", "test_*.py"]
    else:
        cmd = [python_exe, "-m", "unittest", *targets]

    proc = subprocess.run(cmd, cwd=str(root_dir), capture_output=True, text=True, timeout=1800)
    combined_out = ((proc.stdout or "") + "\n" + (proc.stderr or "")).strip()
    tail_out = "\n".join(combined_out.splitlines()[-35:])
    m_ran = re.search(r"Ran\s+(\d+)\s+test", combined_out)
    ran_count = int(m_ran.group(1)) if m_ran else 0
    if proc.returncode != 0 or ran_count == 0:
        return False, {
            "stage": "unit_tests",
            "command": " ".join(cmd),
            "exit_code": proc.returncode,
            "tests_ran": ran_count,
            "output_tail": tail_out,
        }

    return True, {
        "verified_at_utc": _now_iso(),
        "checked_python_files": [p.relative_to(root_dir).as_posix() for p in py_files],
        "checked_json_files": [p.relative_to(root_dir).as_posix() for p in json_files],
        "test_command": " ".join(cmd),
        "tests_exit_code": 0,
        "output_tail": tail_out,
    }


def _reclaim_stale_in_place(tasks: list[dict[str, Any]], stale_minutes: float) -> list[str]:
    if stale_minutes <= 0:
        return []
    cutoff = _now_utc() - timedelta(minutes=stale_minutes)
    reclaimed: list[str] = []
    for t in tasks:
        if t["status"] == "IN_PROGRESS" and t.get("claimed_at_utc"):
            try:
                claimed_dt = datetime.fromisoformat(str(t["claimed_at_utc"]))
                if claimed_dt < cutoff:
                    t["status"] = "PENDING"
                    t["claimed_by"] = None
                    t["claimed_at_utc"] = None
                    reclaimed.append(t["id"])
            except ValueError:
                pass
    return reclaimed


def cmd_status(args: argparse.Namespace, root_dir: Path, state_path: Path) -> int:
    state = _load_state(state_path)
    tasks = state["tasks"]
    by_id = {t["id"]: t for t in tasks}
    eligible_ids = [t["id"] for t in tasks if _is_eligible(t, by_id)]
    if args.json:
        print(json.dumps({"state": state, "eligible": eligible_ids}, ensure_ascii=False, indent=2))
        return 0

    print(f"=== HARNESS & MCP TASK QUEUE ({state_path.relative_to(root_dir).as_posix()}) ===")
    for t in tasks:
        el = " [ELIGIBLE]" if t["id"] in eligible_ids else ""
        deps = ",".join(t.get("depends_on") or []) or "-"
        owner = t.get("claimed_by") or "-"
        print(f"  {t['id']:3s} | {t['status']:11s} | deps={deps:8s} | agent={owner:20s} | {t['title']}{el}")
    print(f"Eligible now: {', '.join(eligible_ids) if eligible_ids else '(none)'}")
    return 0


def cmd_claim(args: argparse.Namespace, root_dir: Path, state_path: Path, plan_path: Path) -> int:
    lock_path = state_path.with_suffix(".lock")
    agent_id = args.agent or f"{socket.gethostname()}-pid{os.getpid()}"
    with _AtomicFileLock(lock_path, timeout_sec=float(args.lock_timeout)):
        state = _load_state(state_path)
        tasks = state["tasks"]
        reclaimed = _reclaim_stale_in_place(tasks, float(args.reclaim_stale_minutes or 0.0))
        by_id = {t["id"]: t for t in tasks}

        if all(t["status"] == "DONE" for t in tasks):
            if reclaimed:
                _save_state_atomic(state_path, state)
                _sync_plan_markdown(plan_path, tasks)
            print(json.dumps({"status": "ALL_DONE", "message": "Toàn bộ 5 Session đã hoàn tất (DONE)."}, ensure_ascii=False, indent=2))
            return 0

        picked: dict[str, Any] | None = None
        if args.task:
            want = args.task.strip().upper()
            if want not in by_id:
                print(json.dumps({"status": "ERROR", "message": f"Unknown task id: {want}"}, ensure_ascii=False), file=sys.stderr)
                return 1
            cand = by_id[want]
            if not _is_eligible(cand, by_id):
                print(
                    json.dumps(
                        {
                            "status": "NOT_ELIGIBLE",
                            "task_id": want,
                            "current_status": cand["status"],
                            "depends_on": {d: by_id[d]["status"] for d in (cand.get("depends_on") or [])},
                        },
                        ensure_ascii=False,
                        indent=2,
                    )
                )
                return 3
            picked = cand
        else:
            for t in tasks:
                if _is_eligible(t, by_id):
                    picked = t
                    break

        if picked is None:
            in_prog = [t["id"] for t in tasks if t["status"] == "IN_PROGRESS"]
            if reclaimed:
                _save_state_atomic(state_path, state)
                _sync_plan_markdown(plan_path, tasks)
            print(
                json.dumps(
                    {
                        "status": "BLOCKED_BY_IN_PROGRESS",
                        "in_progress_tasks": in_prog,
                        "message": "Chưa có task PENDING nào đủ điều kiện mở khóa vì task phụ thuộc đang IN_PROGRESS.",
                    },
                    ensure_ascii=False,
                    indent=2,
                )
            )
            return 3

        picked["status"] = "IN_PROGRESS"
        picked["claimed_by"] = agent_id
        picked["claimed_at_utc"] = _now_iso()
        _save_state_atomic(state_path, state)
        _sync_plan_markdown(plan_path, tasks)

    out = {
        "status": "CLAIMED",
        "reclaimed_stale": reclaimed,
        "task_id": picked["id"],
        "plan_section": picked["plan_section"],
        "title": picked["title"],
        "claimed_by": agent_id,
        "claimed_at_utc": picked["claimed_at_utc"],
        "plan_file": plan_path.relative_to(root_dir).as_posix() if plan_path.is_relative_to(root_dir) else str(plan_path),
        "required_files": picked["required_files"],
        "test_targets": picked["test_targets"],
        "complete_command": f'.venv\\Scripts\\python.exe tools/task_queue.py complete --task {picked["id"]} --note "<tóm tắt bàn giao>"',
    }
    print(json.dumps(out, ensure_ascii=False, indent=2))
    return 0


def cmd_complete(args: argparse.Namespace, root_dir: Path, state_path: Path, plan_path: Path) -> int:
    want = args.task.strip().upper()
    lock_path = state_path.with_suffix(".lock")
    lock_timeout = float(args.lock_timeout)
    with _AtomicFileLock(lock_path, timeout_sec=lock_timeout):
        state = _load_state(state_path)
        by_id = {t["id"]: t for t in state["tasks"]}
        if want not in by_id:
            print(json.dumps({"status": "ERROR", "message": f"Unknown task id: {want}"}, ensure_ascii=False), file=sys.stderr)
            return 1
        cur = by_id[want]
        if cur["status"] == "DONE":
            print(json.dumps({"status": "ALREADY_DONE", "task_id": want}, ensure_ascii=False, indent=2))
            return 0
        if cur["status"] != "IN_PROGRESS":
            print(
                json.dumps(
                    {"status": "ERROR", "message": f"Task {want} đang ở trạng thái {cur['status']}; bắt buộc claim trước khi complete."},
                    ensure_ascii=False,
                ),
                file=sys.stderr,
            )
            return 1
        if args.agent and cur.get("claimed_by") and cur["claimed_by"] != args.agent and not args.force:
            print(
                json.dumps(
                    {"status": "ERROR", "message": f"Task {want} đang thuộc quyền của {cur['claimed_by']} (không khớp {args.agent})."},
                    ensure_ascii=False,
                ),
                file=sys.stderr,
            )
            return 1
        unmet = [d for d in (cur.get("depends_on") or []) if by_id[d]["status"] != "DONE"]
        if unmet:
            print(json.dumps({"status": "ERROR", "message": f"Dependencies chưa DONE: {unmet}"}, ensure_ascii=False), file=sys.stderr)
            return 1
        task_snapshot = dict(cur)

    python_exe = args.python_exe or sys.executable
    ok, report = _verify_task_outputs(root_dir, task_snapshot, python_exe)
    if not ok:
        print(
            json.dumps(
                {
                    "status": "VERIFICATION_FAILED",
                    "task_id": want,
                    "detail": report,
                    "message": "Chưa đạt cổng nghiệm thu tự động. Task vẫn giữ trạng thái IN_PROGRESS — hãy sửa lỗi rồi gọi lại complete.",
                },
                ensure_ascii=False,
                indent=2,
            ),
            file=sys.stderr,
        )
        return 1

    with _AtomicFileLock(lock_path, timeout_sec=lock_timeout):
        state = _load_state(state_path)
        tasks = state["tasks"]
        by_id = {t["id"]: t for t in tasks}
        target = by_id[want]
        target["status"] = "DONE"
        target["completed_at_utc"] = _now_iso()
        target["note"] = (args.note or "").strip() or None
        target["last_verification"] = report
        _save_state_atomic(state_path, state)
        _sync_plan_markdown(plan_path, tasks)
        unlocked = [t["id"] for t in tasks if _is_eligible(t, by_id)]

    print(
        json.dumps(
            {
                "status": "COMPLETED",
                "task_id": want,
                "completed_at_utc": target["completed_at_utc"],
                "unlocked_next_tasks": unlocked,
                "verification": report,
            },
            ensure_ascii=False,
            indent=2,
        )
    )
    return 0


def cmd_reclaim(args: argparse.Namespace, state_path: Path, plan_path: Path) -> int:
    lock_path = state_path.with_suffix(".lock")
    with _AtomicFileLock(lock_path, timeout_sec=float(args.lock_timeout)):
        state = _load_state(state_path)
        tasks = state["tasks"]
        by_id = {t["id"]: t for t in tasks}
        reset_ids: list[str] = []

        if args.task:
            want = args.task.strip().upper()
            if want not in by_id:
                print(json.dumps({"status": "ERROR", "message": f"Unknown task id: {want}"}, ensure_ascii=False), file=sys.stderr)
                return 1
            t = by_id[want]
            if t["status"] == "DONE" and not args.reset_done:
                print(
                    json.dumps({"status": "ERROR", "message": f"Task {want} đã DONE. Truyền thêm --reset-done nếu muốn mở lại."}, ensure_ascii=False),
                    file=sys.stderr,
                )
                return 1
            if t["status"] != "PENDING":
                t["status"] = "PENDING"
                t["claimed_by"] = None
                t["claimed_at_utc"] = None
                t["completed_at_utc"] = None
                t["note"] = None
                reset_ids.append(want)
        elif args.stale_minutes and args.stale_minutes > 0:
            reset_ids.extend(_reclaim_stale_in_place(tasks, float(args.stale_minutes)))
        else:
            print(json.dumps({"status": "ERROR", "message": "Truyền --task <ID> hoặc --stale-minutes <phút>."}, ensure_ascii=False), file=sys.stderr)
            return 1

        _save_state_atomic(state_path, state)
        _sync_plan_markdown(plan_path, tasks)

    print(json.dumps({"status": "RECLAIMED", "tasks": reset_ids}, ensure_ascii=False, indent=2))
    return 0


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(prog="task_queue.py")
    p.add_argument("--root-dir", default=None)
    p.add_argument("--state-file", default=None)
    p.add_argument("--plan-file", default=None)
    p.add_argument("--lock-timeout", type=float, default=30.0)
    sub = p.add_subparsers(dest="subcmd", required=True)

    p_st = sub.add_parser("status")
    p_st.add_argument("--json", action="store_true")

    p_cl = sub.add_parser("claim")
    p_cl.add_argument("--agent", default=None)
    p_cl.add_argument("--task", default=None)
    p_cl.add_argument("--reclaim-stale-minutes", type=float, default=0.0)

    p_cp = sub.add_parser("complete")
    p_cp.add_argument("--task", required=True)
    p_cp.add_argument("--note", default="")
    p_cp.add_argument("--agent", default=None)
    p_cp.add_argument("--force", action="store_true")
    p_cp.add_argument("--python-exe", default=None)

    p_rc = sub.add_parser("reclaim")
    p_rc.add_argument("--task", default=None)
    p_rc.add_argument("--stale-minutes", type=float, default=0.0)
    p_rc.add_argument("--reset-done", action="store_true")
    return p


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    root_dir = Path(args.root_dir).resolve() if args.root_dir else DEFAULT_ROOT
    state_path = Path(args.state_file).resolve() if args.state_file else (root_dir / "docs" / "harness_tasks_state.json")
    plan_path = Path(args.plan_file).resolve() if args.plan_file else (root_dir / "docs" / "HARNESS_MCP_PLAN.md")

    try:
        if args.subcmd == "status":
            return cmd_status(args, root_dir, state_path)
        if args.subcmd == "claim":
            return cmd_claim(args, root_dir, state_path, plan_path)
        if args.subcmd == "complete":
            return cmd_complete(args, root_dir, state_path, plan_path)
        if args.subcmd == "reclaim":
            return cmd_reclaim(args, state_path, plan_path)
        return 1
    except TimeoutError as exc:
        err_json = json.dumps(
            {"status": "LOCK_TIMEOUT", "error": "TimeoutError", "message": str(exc)},
            ensure_ascii=False,
        )
        print(err_json)
        print(err_json, file=sys.stderr)
        return 4
    except Exception as exc:
        err_json = json.dumps(
            {"status": "ERROR", "error": type(exc).__name__, "message": str(exc)},
            ensure_ascii=False,
        )
        if args.subcmd == "claim" or getattr(args, "json", False):
            print(err_json)
        print(err_json, file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())

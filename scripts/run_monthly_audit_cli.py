from __future__ import annotations

import argparse
import os
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
PY = sys.executable


def build_monthly_commands(days: int = 30) -> list[list[str]]:
    return [
        [PY, "scripts/monthly_strategy_audit.py", "--days", str(days)],
        [PY, "tools/agent_bus.py", "build", "--quiet", "--no-route"],
    ]


def main(argv: list[str] | None = None) -> int:
    for _stream in (sys.stdout, sys.stderr):
        if hasattr(_stream, "reconfigure"):
            try:
                _stream.reconfigure(encoding="utf-8", errors="replace")
            except Exception:
                pass
    parser = argparse.ArgumentParser()
    parser.add_argument("--days", type=int, default=30)
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args(argv)
    if int(args.days) <= 0:
        print("[!] --days must be > 0.", file=sys.stderr)
        return 1

    commands = build_monthly_commands(days=args.days)
    child_env = {**os.environ, "PYTHONUTF8": "1", "PYTHONIOENCODING": "utf-8"}
    for cmd in commands:
        print(f"$ {' '.join(cmd)}", flush=True)
        if args.dry_run:
            continue
        try:
            rc = subprocess.call(cmd, cwd=ROOT, env=child_env)
        except OSError as exc:
            print(f"[!] Failed to launch command ({exc}): {' '.join(cmd)}", file=sys.stderr, flush=True)
            return 1
        if rc != 0:
            print(f"[!] Command failed with exit code {rc}: {' '.join(cmd)}", flush=True)
            return rc
    return 0


if __name__ == "__main__":
    sys.exit(main())

from __future__ import annotations

import argparse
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
    parser = argparse.ArgumentParser()
    parser.add_argument("--days", type=int, default=30)
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args(argv)

    commands = build_monthly_commands(days=args.days)
    for cmd in commands:
        print(f"$ {' '.join(cmd)}", flush=True)
        if args.dry_run:
            continue
        rc = subprocess.call(cmd, cwd=ROOT)
        if rc != 0:
            print(f"[!] Command failed with exit code {rc}: {' '.join(cmd)}", flush=True)
            return rc
    return 0


if __name__ == "__main__":
    sys.exit(main())

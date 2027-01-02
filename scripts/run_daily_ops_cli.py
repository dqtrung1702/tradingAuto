from __future__ import annotations

import argparse
import os
import subprocess
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
PY = sys.executable
VN_TZ = timezone(timedelta(hours=7))


def build_daily_commands(
    now_vn: datetime,
    days: int = 14,
    promo_days: int = 30,
) -> list[list[str]]:
    since_vn = (now_vn - timedelta(days=1)).strftime("%Y-%m-%d 04:00")
    parity_cmd = [
        PY,
        "tools/parity_drift_audit.py",
        "--run-backtest",
        "--since-vn",
        since_vn,
    ]
    if now_vn.weekday() == 0:
        parity_cmd.extend(["--symbols", "BTCUSDc"])
    return [
        [PY, "scripts/tuning_run.py", "--days", str(days), "--no-purge"],
        parity_cmd,
        [PY, "scripts/daily_flow_promotion_audit.py", "--days", str(promo_days)],
        [PY, "tools/agent_bus.py", "build", "--quiet"],
    ]


def main(argv: list[str] | None = None) -> int:
    for _stream in (sys.stdout, sys.stderr):
        if hasattr(_stream, "reconfigure"):
            try:
                _stream.reconfigure(encoding="utf-8", errors="replace")
            except Exception:
                pass
    parser = argparse.ArgumentParser()
    parser.add_argument("--days", type=int, default=14)
    parser.add_argument("--promo-days", type=int, default=30)
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args(argv)
    if int(args.days) <= 0 or int(args.promo_days) <= 0:
        print("[!] --days and --promo-days must be > 0.", file=sys.stderr)
        return 1

    now_vn = datetime.now(VN_TZ)
    commands = build_daily_commands(now_vn, days=args.days, promo_days=args.promo_days)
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

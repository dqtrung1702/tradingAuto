from __future__ import annotations

import os
from pathlib import Path
import sys
import time

import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))
if str(ROOT / "scripts") not in sys.path:
    sys.path.insert(0, str(ROOT / "scripts"))

import scripts.backtest_live_parity as btlp
from tools import quant_tournament_harness as qth


def main() -> int:
    t0 = time.monotonic()
    orig_report_check = btlp.summarize_execution_source_split
    print(f"RAM before: {qth.query_system_memory_gb()}", flush=True)
    old_argv = list(sys.argv)
    try:
        for sym in ("BTCUSDc", "XAUUSDc", "EURUSDc", "GBPUSDc", "USDJPYc", "USTECc", "USOILc"):
            ts = time.monotonic()
            sys.argv = [
                "backtest_live_parity.py",
                "--symbols",
                sym,
                "--since-vn",
                "2026-11-12 07:28",
                "--no-save-manifest",
            ]
            btlp.main()
            print(f">>> TIMING {sym} (45d): {time.monotonic() - ts:.2f}s <<<", flush=True)
    finally:
        sys.argv = old_argv
    print(f"TOTAL 45d ALL 7 SYMBOLS (34 FLOWS): {time.monotonic() - t0:.2f}s | fn={orig_report_check.__name__}", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

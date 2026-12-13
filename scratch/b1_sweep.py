import os
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "scripts"))


def worker(rr: float, tag: str) -> int:
    import backtest_live_parity as bt

    orig = bt.backtest_l1_v2_flow

    def patched(*a, **kw):
        kw["primary_rr"] = rr
        ov = dict(kw.get("sl_tp_overrides") or {})
        ov["tp_floor_override"] = min(float(ov.get("tp_floor_override") or 1e9), 420.0 * rr)
        kw["sl_tp_overrides"] = ov
        return orig(*a, **kw)

    bt.backtest_l1_v2_flow = patched
    out = ROOT / "scratch" / "sweep_runs" / tag
    out.mkdir(parents=True, exist_ok=True)
    sys.argv = [
        "bt", "--symbols", "BTCUSDc", "--flows", "B1",
        "--since-vn", "2026-01-01 00:00", "--manifest-dir", str(out),
    ]
    return bt.main()


if __name__ == "__main__":
    if len(sys.argv) >= 3 and sys.argv[1] == "--worker":
        raise SystemExit(worker(float(sys.argv[2]), sys.argv[3]))
    rrs = [float(x) for x in sys.argv[1:]] or [1.2, 1.3, 1.4, 1.5, 1.6, 1.8, 2.0]
    procs = []
    for rr in rrs:
        tag = f"rr{rr}"
        log = open(ROOT / "scratch" / f"sweep_{tag}.log", "w", encoding="utf-8")
        procs.append(subprocess.Popen(
            [sys.executable, __file__, "--worker", str(rr), tag],
            stdout=log, stderr=subprocess.STDOUT, cwd=str(ROOT),
        ))
    for p in procs:
        p.wait()

import json
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "scripts"))


def worker(spec: dict, tag: str) -> int:
    import backtest_live_parity as bt

    orig = bt.backtest_l1_v2_flow

    def patched(*a, **kw):
        if "cnt" in spec:
            kw["max_macro_e21_counter_atr"] = spec["cnt"]
        ov = dict(kw.get("sl_tp_overrides") or {})
        for k_in, k_out in (("ceil", "tp_ceiling_override"), ("floor", "tp_floor_override")):
            if k_in in spec:
                ov[k_out] = spec[k_in]
        kw["sl_tp_overrides"] = ov
        return orig(*a, **kw)

    bt.backtest_l1_v2_flow = patched
    out = ROOT / "scratch" / "sweep2_runs" / tag
    out.mkdir(parents=True, exist_ok=True)
    sys.argv = ["bt", "--symbols", "BTCUSDc", "--flows", "B1", "--since-vn", "2026-01-01 00:00", "--manifest-dir", str(out)]
    return bt.main()


if __name__ == "__main__":
    if len(sys.argv) >= 4 and sys.argv[1] == "--worker":
        raise SystemExit(worker(json.loads(sys.argv[2]), sys.argv[3]))
    specs = {
        "cnt0.0": {"cnt": 0.0}, "cnt0.1": {"cnt": 0.1}, "cnt0.25": {"cnt": 0.25},
        "cnt0.5": {"cnt": 0.5}, "cnt1.0": {"cnt": 1.0}, "cntNone": {"cnt": None},
        "ceil1400": {"ceil": 1400.0, "floor": 672.0}, "ceil2200": {"ceil": 2200.0}, "ceil2800": {"ceil": 2800.0},
    }
    procs = []
    for tag, sp in specs.items():
        log = open(ROOT / "scratch" / f"sweep2_{tag}.log", "w", encoding="utf-8")
        procs.append(subprocess.Popen([sys.executable, __file__, "--worker", json.dumps(sp), tag], stdout=log, stderr=subprocess.STDOUT, cwd=str(ROOT)))
    for p in procs:
        p.wait()

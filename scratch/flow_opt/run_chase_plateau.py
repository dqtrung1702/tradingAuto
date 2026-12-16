import argparse
import dataclasses
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "scripts"))

import backtest_live_parity as bt
from app.configs import symbol_profiles as sp


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--chase", type=float, required=True)
    ap.add_argument("bt_args", nargs=argparse.REMAINDER)
    a = ap.parse_args()

    orig_get = bt.get_symbol_profile

    def patched_get(sym: str):
        p = orig_get(sym)
        if p is not None and p.symbol in ("GBPUSDc", "USDJPYc"):
            return dataclasses.replace(p, l1_default_max_chase_atr=float(a.chase))
        return p

    bt.get_symbol_profile = patched_get
    sp.get_symbol_profile = patched_get

    rest = [x for x in a.bt_args if x != "--"]
    sys.argv = ["backtest_live_parity.py"] + rest
    return bt.main()


if __name__ == "__main__":
    raise SystemExit(main())

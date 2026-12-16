import argparse
import bisect
import dataclasses
import sys
from pathlib import Path

import pandas as pd

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "scripts"))

import backtest_live_parity as bt
from app.smc_strategy import determine_structure_bias

FRAMES_BY_SYMBOL: dict[str, dict[str, pd.DataFrame]] = {}
HTF_CACHE: dict[tuple[str, str], tuple[pd.DataFrame, list]] = {}
BIAS_CACHE: dict[tuple[str, str, int, int], str | None] = {}

_OrigStream = bt.SymbolPriceStream


class CapturingStream(_OrigStream):
    def __init__(self, symbol, frames, *a, **k):
        FRAMES_BY_SYMBOL[symbol] = frames
        super().__init__(symbol, frames, *a, **k)


def install_htf_gate(flow_ids: set[str], htf_tf: str, left_override: int | None) -> None:
    orig = bt._compute_live_sl_tp

    def gated(symbol, flow_id, side, entry, z, t_sub, s_sub, m_sub, **kw):
        if flow_id in flow_ids:
            trig_tf = kw.get("trig_tf")
            bc = pd.to_datetime(t_sub["datetime"].iloc[-1], utc=True) + bt.TIMEFRAMES[trig_tf]
            key = (symbol, htf_tf)
            if key not in HTF_CACHE:
                frames = FRAMES_BY_SYMBOL[symbol]
                df = bt._ensure_tf_frame(frames, htf_tf).copy()
                df["datetime"] = pd.to_datetime(df["datetime"], utc=True)
                df = df.sort_values("datetime").reset_index(drop=True)
                cls = (df["datetime"] + bt.TIMEFRAMES[htf_tf]).tolist()
                HTF_CACHE[key] = (df, cls)
            df, cls = HTF_CACHE[key]
            idx = bisect.bisect_right(cls, bc)
            left = int(left_override if left_override is not None else kw.get("swing_left", 2))
            bkey = (symbol, htf_tf, idx, left)
            if bkey not in BIAS_CACHE:
                sub = df.iloc[max(0, idx - 80): idx].reset_index(drop=True)
                BIAS_CACHE[bkey] = determine_structure_bias(sub, left=left) if len(sub) >= 12 else None
            if BIAS_CACHE[bkey] != side:
                return None
        return orig(symbol, flow_id, side, entry, z, t_sub, s_sub, m_sub, **kw)

    bt._compute_live_sl_tp = gated


def install_cfg_override(overrides: dict[str, dict]) -> None:
    orig = bt._load_experimental_configs

    def patched():
        out = []
        for c in orig():
            if c.flow_id in overrides:
                c = dataclasses.replace(c, **overrides[c.flow_id])
            out.append(c)
        return out

    bt._load_experimental_configs = patched


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--variant", required=True)
    ap.add_argument("--gate-flows", default="X2,O2")
    ap.add_argument("--htf", default="4h")
    ap.add_argument("--left", type=int, default=None)
    ap.add_argument("--be", type=float, default=None)
    ap.add_argument("--macro-tf", default=None)
    ap.add_argument("bt_args", nargs=argparse.REMAINDER)
    a = ap.parse_args()
    bt.SymbolPriceStream = CapturingStream
    flows = {f.strip().upper() for f in a.gate_flows.split(",") if f.strip()}
    if a.variant == "htf_gate":
        install_htf_gate(flows, a.htf, a.left)
    elif a.variant == "macro_tf":
        install_cfg_override({f: {"macro_tf": a.macro_tf} for f in flows})
    elif a.variant == "be":
        bt.BE_TRIGGER_RR = float(a.be)
    elif a.variant != "base":
        raise SystemExit(f"unknown variant {a.variant}")
    rest = [x for x in a.bt_args if x != "--"]
    sys.argv = ["backtest_live_parity.py"] + rest
    return bt.main()


if __name__ == "__main__":
    raise SystemExit(main())

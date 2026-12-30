from __future__ import annotations

import sys
from collections import defaultdict
from pathlib import Path
from typing import Any

import numpy as np

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from scratch.optimize_market_context import _extract_features, _load_or_build_cache
from scratch.verify_market_context import _compute_metrics


def _poi_group(poi_kind: str) -> str:
    if poi_kind in ("strong_ob", "composite_poi", "breaker_ob", "liq_flip_retest"):
        return "POI_OB_FLIP"
    if poi_kind == "ema_pullback":
        return "EMA_PULLBACK"
    if poi_kind in ("range_breakout", "liq_breakout"):
        return "BREAKOUT"
    if poi_kind in ("sfp_sweep", "v_reversal_breakout", "swing_sweep_div"):
        return "SWEEP_REV"
    return "MEAN_REV"


def main() -> int:
    data = _load_or_build_cache()
    rows = _extract_features(data)

    print("=== 1. EXPECTANCY BY (POI_GROUP x LEG_COUNT_BUCKET) ===", flush=True)
    buckets: dict[tuple[str, str], list[Any]] = defaultdict(list)
    for r in rows:
        grp = _poi_group(r["poi_kind"])
        lc = r["leg_count"]
        lb = "0" if lc == 0 else ("1-2" if lc <= 2 else "3+")
        buckets[(grp, lb)].append(r["trade"])
    for (grp, lb), trs in sorted(buckets.items()):
        m = _compute_metrics(trs)
        print(f"  {grp:13s} | legs={lb:3s} | n={m['n']:3d} Net={m['net_r']:+6.2f}R PF={m['pf']:4.2f} Exp={m['exp']:+.3f}R", flush=True)

    print("\n=== 2. EXPECTANCY BY (POI_GROUP x DIST_ORIGIN_ATR_BUCKET) ===", flush=True)
    dbuckets: dict[tuple[str, str], list[Any]] = defaultdict(list)
    for r in rows:
        grp = _poi_group(r["poi_kind"])
        d = r["dist_origin_atr"]
        db = "<2" if d < 2.0 else ("2-5" if d < 5.0 else ("5-8" if d < 8.0 else "8+"))
        dbuckets[(grp, db)].append(r["trade"])
    for (grp, db), trs in sorted(dbuckets.items()):
        m = _compute_metrics(trs)
        print(f"  {grp:13s} | dist={db:3s} | n={m['n']:3d} Net={m['net_r']:+6.2f}R PF={m['pf']:4.2f} Exp={m['exp']:+.3f}R", flush=True)

    print("\n=== 3. EXPECTANCY BY (POI_GROUP x SETUP_ALIGN_MACRO) ===", flush=True)
    abuckets: dict[tuple[str, str], list[Any]] = defaultdict(list)
    for r in rows:
        grp = _poi_group(r["poi_kind"])
        al = "ALIGNED" if r["setup_bias"] == r["macro_bias"] else ("NONE" if r["setup_bias"] is None else "COUNTER")
        abuckets[(grp, al)].append(r["trade"])
    for (grp, al), trs in sorted(abuckets.items()):
        m = _compute_metrics(trs)
        print(f"  {grp:13s} | setup={al:7s} | n={m['n']:3d} Net={m['net_r']:+6.2f}R PF={m['pf']:4.2f} Exp={m['exp']:+.3f}R", flush=True)

    print("\n=== 4. EXPECTANCY BY (POI_GROUP x STRETCH_DIR_ATR) ===", flush=True)
    sbuckets: dict[tuple[str, str], list[Any]] = defaultdict(list)
    for r in rows:
        grp = _poi_group(r["poi_kind"])
        st = r["stretch_dir"]
        sb = "<0" if st < 0 else ("0-1.5" if st < 1.5 else ("1.5-2.5" if st < 2.5 else "2.5+"))
        sbuckets[(grp, sb)].append(r["trade"])
    for (grp, sb), trs in sorted(sbuckets.items()):
        m = _compute_metrics(trs)
        print(f"  {grp:13s} | stretch={sb:7s} | n={m['n']:3d} Net={m['net_r']:+6.2f}R PF={m['pf']:4.2f} Exp={m['exp']:+.3f}R", flush=True)

    print("\n=== 5. EXPECTANCY BY (POI_GROUP x TIGHT_BOX<=2.2ATR_STATUS) ===", flush=True)
    bbuckets: dict[tuple[str, str], list[Any]] = defaultdict(list)
    for r in rows:
        grp = _poi_group(r["poi_kind"])
        lbox = r["boxes"][2.2]
        if lbox is None:
            st = "NO_BOX"
        elif lbox.status == "ACTIVE":
            inside = lbox.box_low <= r["cur_px"] <= lbox.box_high
            st = "ACTIVE_IN" if inside else "ACTIVE_OUT"
        else:
            brk_side = "buy" if lbox.status == "BROKEN_UP" else "sell"
            st = "BRK_ALIGN" if r["trade"].side == brk_side else "BRK_COUNTER"
        bbuckets[(grp, st)].append(r["trade"])
    for (grp, st), trs in sorted(bbuckets.items()):
        m = _compute_metrics(trs)
        print(f"  {grp:13s} | box={st:11s} | n={m['n']:3d} Net={m['net_r']:+6.2f}R PF={m['pf']:4.2f} Exp={m['exp']:+.3f}R", flush=True)

    return 0


if __name__ == "__main__":
    raise SystemExit(main())

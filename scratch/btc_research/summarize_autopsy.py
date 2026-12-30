from __future__ import annotations

from collections import Counter
import json
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]


def main() -> None:
    d = json.loads((ROOT / "scratch" / "btc_research" / "autopsy_aug15.json").read_text(encoding="utf-8"))
    by_f: dict[str, dict[str, object]] = {}
    for t in d["trades_enriched"]:
        fid = str(t["flow_id"])
        rec = by_f.setdefault(
            fid,
            {"n": 0, "sl": 0, "net": 0.0, "path": Counter(), "sess": Counter(), "side": Counter()},
        )
        rec["n"] = int(rec["n"]) + 1
        rec["net"] = float(rec["net"]) + float(t["r_mult"])
        rec["sess"][str(t["session_utc"])] += float(t["r_mult"])
        rec["side"][str(t["side"])] += float(t["r_mult"])
        if str(t["outcome"]).upper() == "SL":
            rec["sl"] = int(rec["sl"]) + 1
            rec["path"][str(t["sl_pathology"])] += 1

    for fid in sorted(by_f, key=lambda x: int(x[1:])):
        r = by_f[fid]
        side_d = {k: round(v, 2) for k, v in r["side"].items()}
        sess_d = {k: round(v, 2) for k, v in r["sess"].items()}
        print(
            f"{fid:3s} | n={r['n']:2d} Net={r['net']:+6.2f}R SL={r['sl']:2d} "
            f"| path={dict(r['path'])} | side={side_d} | sess={sess_d}"
        )


if __name__ == "__main__":
    main()

from __future__ import annotations

import json
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[2]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from tools.radartrading_ops.safe_patch import _write_json_atomic


def main() -> None:
    seed_path = ROOT / "configs" / "flows_seed.json"
    seed = json.loads(seed_path.read_text(encoding="utf-8"))
    for fid in ("X1", "X5", "B1", "B9", "E1"):
        if fid in seed:
            seed[fid]["live_mode"] = True
    _write_json_atomic(seed_path, seed)
    print("Restored seed live_mode=True for X1, X5, B1, B9, E1.")


if __name__ == "__main__":
    main()

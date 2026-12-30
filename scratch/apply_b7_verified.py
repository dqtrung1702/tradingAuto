from __future__ import annotations

import json
from pathlib import Path
import subprocess
import sys

ROOT = Path(__file__).resolve().parents[1]
PY = str(ROOT / ".venv" / "Scripts" / "python.exe")
MCP = str(ROOT / "tools" / "radartrading_mcp.py")


def call_mcp(tool: str, payload: dict) -> dict:
    proc = subprocess.run(
        [PY, MCP, "--cli", tool, "--args", json.dumps(payload, ensure_ascii=False)],
        cwd=ROOT,
        capture_output=True,
        text=True,
        encoding="utf-8",
    )
    if proc.returncode != 0:
        raise RuntimeError(f"MCP {tool} failed ({proc.returncode}):\nSTDOUT:\n{proc.stdout}\nSTDERR:\n{proc.stderr}")
    return json.loads(proc.stdout)


def main() -> int:
    base_rec = "scratch/tournaments/btc_sl_tp_28d/marginal_and_oos28d/recent_28d/grid/base_00/run_20261228T004403Z_b88b30a2.json"
    cand_rec = "scratch/tournaments/btc_sl_tp_28d/marginal_and_oos28d/recent_28d/grid/var_1/run_20261228T004513Z_91a225e9.json"
    base_oos = "scratch/tournaments/btc_sl_tp_28d/marginal_and_oos28d/prior_28d_oos_sliced/base_00_prior28d.json"
    cand_oos = "scratch/tournaments/btc_sl_tp_28d/marginal_and_oos28d/prior_28d_oos_sliced/var_1_prior28d.json"

    cmp_rec = call_mcp(
        "radartrading_compare_manifests",
        {"baseline_manifest": base_rec, "candidate_manifest": cand_rec, "flows": "B7"},
    )
    cmp_oos = call_mcp(
        "radartrading_compare_manifests",
        {"baseline_manifest": base_oos, "candidate_manifest": cand_oos, "flows": "B7"},
    )
    applied = call_mcp(
        "radartrading_apply_verified_update",
        {
            "flow_id": "B7",
            "updates": {"buffer_atr_mult": 0.50},
            "baseline_manifest": base_rec,
            "candidate_manifest": cand_rec,
            "require_ab_pass": True,
            "hot_reload": True,
        },
    )
    roster = call_mcp("radartrading_get_roster_ssot", {"flow_id": "B7"})
    b7_entry = (roster.get("flows") or {}).get("B7") or {}

    out_path = ROOT / "scratch" / "tournaments" / "btc_sl_tp_28d" / "b7_applied_verification.json"
    out_path.write_text(
        json.dumps(
            {
                "ab_recent_28d": cmp_rec,
                "ab_prior_28d_oos": cmp_oos,
                "apply_result": applied,
                "b7_ssot": b7_entry,
            },
            ensure_ascii=False,
            indent=2,
        ),
        encoding="utf-8",
    )
    print(
        json.dumps(
            {
                "apply_ok": applied.get("ok"),
                "b7_buffer_atr_mult": (b7_entry.get("key_params") or {}).get("buffer_atr_mult"),
                "b7_config_sources": b7_entry.get("config_sources"),
                "b7_ignored_keys": b7_entry.get("ignored_override_keys"),
            },
            ensure_ascii=False,
        )
    )
    return 0 if applied.get("ok") else 1


if __name__ == "__main__":
    sys.exit(main())

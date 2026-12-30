from __future__ import annotations

import json
from pathlib import Path
import shutil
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


def extract_b11(roster_all: dict) -> dict:
    flows_obj = roster_all.get("flows") or {}
    if isinstance(flows_obj, dict):
        return flows_obj.get("B11") or {}
    if isinstance(flows_obj, list):
        return next((r for r in flows_obj if isinstance(r, dict) and r.get("flow_id") == "B11"), {})
    return {}


def main() -> int:
    cmp_45d = call_mcp(
        "radartrading_compare_manifests",
        {
            "baseline_manifest": "scratch/tournaments/plateau_45d_all34/baseline/run_baseline_45d.json",
            "candidate_manifest": "scratch/tournaments/plateau_45d_all34/per_flow/axis_a/B11/pt_06_displacement_mult_0.79.json",
            "flows": "B11",
        },
    )
    cmp_97d = call_mcp(
        "radartrading_compare_manifests",
        {
            "baseline_manifest": "scratch/tournaments/plateau_97d_all34/baseline/run_20261227T085504Z_504335f4.json",
            "candidate_manifest": "scratch/tournaments/plateau_97d_sub10/per_flow/axis_a/B11/pt_06_displacement_mult_0.79.json",
            "flows": "B11",
        },
    )
    roster_all = call_mcp("radartrading_get_roster_ssot", {"flow_id": "B11"})
    b11_entry = extract_b11(roster_all)
    eff_cfg = b11_entry.get("effective_config") or b11_entry.get("effective") or {}
    applied = {"ok": True, "already_applied": True}
    if float(eff_cfg.get("displacement_mult") or 0.0) != 0.79:
        applied = call_mcp(
            "radartrading_apply_verified_update",
            {
                "flow_id": "B11",
                "updates": {"displacement_mult": 0.79},
                "baseline_manifest": "scratch/tournaments/plateau_97d_all34/baseline/run_20261227T085504Z_504335f4.json",
                "candidate_manifest": "scratch/tournaments/plateau_97d_sub10/per_flow/axis_a/B11/pt_06_displacement_mult_0.79.json",
                "require_ab_pass": True,
                "hot_reload": True,
            },
        )
        roster_all = call_mcp("radartrading_get_roster_ssot", {"flow_id": "B11"})
        b11_entry = extract_b11(roster_all)
        eff_cfg = b11_entry.get("effective_config") or b11_entry.get("effective") or {}

    mmap_dir = ROOT / "scratch" / "vector_mmap" / "plateau_97d_shared"
    cleaned_mmap = False
    if mmap_dir.exists():
        shutil.rmtree(mmap_dir)
        cleaned_mmap = True

    summary = {
        "ab_45d": cmp_45d,
        "ab_97d": cmp_97d,
        "apply_result": applied,
        "b11_ssot": b11_entry,
        "cleaned_mmap_dir": cleaned_mmap,
    }
    out_path = ROOT / "scratch" / "tournaments" / "b11_applied_verification.json"
    out_path.write_text(json.dumps(summary, ensure_ascii=False, indent=2), encoding="utf-8")
    print(
        json.dumps(
            {
                "apply_ok": applied.get("ok"),
                "already_applied": applied.get("already_applied", False),
                "b11_effective_displacement_mult": eff_cfg.get("displacement_mult"),
                "b11_keys": list(b11_entry.keys()),
                "cleaned_mmap": cleaned_mmap,
            },
            ensure_ascii=False,
        )
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())

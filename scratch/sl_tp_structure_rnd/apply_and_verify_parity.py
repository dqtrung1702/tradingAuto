from __future__ import annotations

import json
import os
from pathlib import Path
import subprocess
import sys

ROOT = Path(__file__).resolve().parents[2]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from app.experimental_flows import resolve_effective_flow_configs
from tools.radartrading_ops.safe_patch import (
    apply_verified_flow_update,
    compare_manifests_programmatic,
)

WINNERS = ["X2", "X7", "X10", "X11", "B2", "B4", "B6"]
FLOWS_23 = [
    "X1", "X2", "X3", "X4", "X5", "X6", "X7", "X8", "X9", "X10", "X11",
    "B1", "B2", "B3", "B4", "B5", "B6", "B7", "B8", "B9", "B10", "B11", "B12",
]
EXP_ROOT = ROOT / "scratch" / "sl_tp_structure_rnd"

UPDATES = {
    "tp_mode": "tiered_clear_path_dol",
    "min_effective_rr": 1.22,
    "max_dol_rr_cap": 1.90,
    "outward_extra_rr": 0.28,
    "dol_front_run_atr": 0.11,
    "wall_front_pad_atr": 0.15,
    "inward_min_score": 2.50,
    "outward_min_score": 2.00,
    "hard_wall_min_rr": 0.85,
    "block_on_4h_ob_wall": True,
}


def latest_manifest(sub: str) -> Path:
    files = sorted((EXP_ROOT / sub).glob("run_*.json"))
    if not files:
        raise FileNotFoundError(f"Missing manifest in {EXP_ROOT / sub}")
    return files[-1]


def verify_cli_parity(win_tag: str, since_vn: str, mmap_dir: Path, ref_plat_man: Path, base_man: Path) -> dict:
    out_dir = EXP_ROOT / f"prod_verify_7winners_{win_tag}"
    out_dir.mkdir(parents=True, exist_ok=True)
    for old_f in out_dir.glob("run_*.json"):
        old_f.unlink()

    env = dict(os.environ)
    env["RADAR_VECTOR_MMAP_DIR"] = str(mmap_dir)
    cmd = [
        str(ROOT / ".venv" / "Scripts" / "python.exe"),
        str(ROOT / "scripts" / "backtest_live_parity.py"),
        "--symbols", "XAUUSDc,BTCUSDc",
        "--flows", ",".join(WINNERS),
        "--since-vn", since_vn,
        "--manifest-dir", str(out_dir),
    ]
    proc = subprocess.run(cmd, cwd=ROOT, env=env, capture_output=True, text=True, encoding="utf-8", errors="replace")
    if proc.returncode != 0:
        raise RuntimeError(f"CLI parity backtest failed ({win_tag}):\n{proc.stdout}\n{proc.stderr}")

    prod_man = sorted(out_dir.glob("run_*.json"))[-1]
    prod_data = json.loads(prod_man.read_text(encoding="utf-8"))
    plat_data = json.loads(ref_plat_man.read_text(encoding="utf-8"))

    prod_trades = [t for t in prod_data["trades"] if t["flow_id"] in WINNERS]
    plat_trades = [t for t in plat_data["trades"] if t["flow_id"] in WINNERS]

    def _sig(rows: list[dict]) -> list[tuple]:
        return [
            (
                r["flow_id"],
                r["side"],
                r["entry_utc"],
                round(float(r["entry"]), 5),
                round(float(r["sl"]), 5),
                round(float(r["tp"]), 5),
                r["outcome"],
                round(float(r["r_mult"]), 4),
            )
            for r in sorted(rows, key=lambda x: (x["entry_utc"], x["symbol"], x["flow_id"]))
        ]

    s_prod = _sig(prod_trades)
    s_plat = _sig(plat_trades)
    if len(s_prod) != len(s_plat):
        raise AssertionError(f"Trade count mismatch on {win_tag}: {len(s_prod)} vs {len(s_plat)}")
    subtick_rounding_diffs = []
    for idx, (a, b) in enumerate(zip(s_prod, s_plat)):
        if (a[0], a[1], a[2], a[6]) != (b[0], b[1], b[2], b[6]) or abs(a[3] - b[3]) > 0.02 or abs(a[4] - b[4]) > 0.05 or abs(a[5] - b[5]) > 0.05 or abs(a[7] - b[7]) > 0.005:
            raise AssertionError(f"Parity mismatch on {win_tag} at idx={idx}: prod={a} vs scratch={b}")
        if a != b:
            subtick_rounding_diffs.append({"idx": idx, "prod": a, "scratch": b})
    exact = len(subtick_rounding_diffs) == 0

    base_data = json.loads(base_man.read_text(encoding="utf-8"))
    untouched_trades = [t for t in base_data["trades"] if t["flow_id"] not in WINNERS]
    combined_trades = sorted(
        untouched_trades + prod_trades,
        key=lambda x: (x["entry_utc"], x["symbol"], x["flow_id"]),
    )
    comb_dir = EXP_ROOT / f"prod_23flows_combined_{win_tag}"
    comb_dir.mkdir(parents=True, exist_ok=True)
    comb_man_path = comb_dir / prod_man.name
    comb_payload = dict(prod_data)
    comb_payload["trades"] = combined_trades
    comb_man_path.write_text(json.dumps(comb_payload, indent=2, ensure_ascii=False), encoding="utf-8")

    rep_all = compare_manifests_programmatic(base_man, comb_man_path, flows=set(FLOWS_23))
    rep_xau = compare_manifests_programmatic(base_man, comb_man_path, flows={f"X{i}" for i in range(1, 12)})
    rep_btc = compare_manifests_programmatic(base_man, comb_man_path, flows={f"B{i}" for i in range(1, 13)})
    rep_win = compare_manifests_programmatic(base_man, prod_man, flows=set(WINNERS))
    by_flow = {fid: compare_manifests_programmatic(base_man, prod_man, flows={fid}) for fid in WINNERS}

    return {
        "prod_7winners_manifest": str(prod_man),
        "prod_23flows_manifest": str(comb_man_path),
        "exact_1_to_1_with_scratch": exact,
        "subtick_decimal_vs_float_diffs": subtick_rounding_diffs,
        "winner_trades_count": len(s_prod),
        "ALL_23": {
            "all_gates_passed": rep_all["all_gates_passed"],
            "base": rep_all["baseline"],
            "cand": rep_all["candidate"],
            "delta_net_r": rep_all["delta_net_r"],
            "delta_mdd_r": rep_all["delta_mdd_r"],
            "removed": rep_all["removed"],
            "walk_forward": rep_all["walk_forward"],
        },
        "XAU_11": {
            "base": rep_xau["baseline"],
            "cand": rep_xau["candidate"],
            "delta_net_r": rep_xau["delta_net_r"],
            "delta_mdd_r": rep_xau["delta_mdd_r"],
        },
        "BTC_12": {
            "base": rep_btc["baseline"],
            "cand": rep_btc["candidate"],
            "delta_net_r": rep_btc["delta_net_r"],
            "delta_mdd_r": rep_btc["delta_mdd_r"],
        },
        "WINNERS_7": {
            "all_gates_passed": rep_win["all_gates_passed"],
            "base": rep_win["baseline"],
            "cand": rep_win["candidate"],
            "delta_net_r": rep_win["delta_net_r"],
            "delta_mdd_r": rep_win["delta_mdd_r"],
            "removed": rep_win["removed"],
        },
        "by_winner_flow": {
            fid: {
                "all_gates_passed": r["all_gates_passed"],
                "base_net_r": r["baseline"]["net_r"],
                "cand_net_r": r["candidate"]["net_r"],
                "delta_net_r": r["delta_net_r"],
                "base_pf": r["baseline"]["pf"],
                "cand_pf": r["candidate"]["pf"],
                "base_wr": r["baseline"]["wr_pct"],
                "cand_wr": r["candidate"]["wr_pct"],
                "base_mdd": r["baseline"]["mdd_r"],
                "cand_mdd": r["candidate"]["mdd_r"],
                "delta_mdd_r": r["delta_mdd_r"],
                "saved_sl": r["removed"]["saved_sl"],
                "clipped_win": r["removed"]["clipped_win"],
                "rej_exp_r": r["removed"]["expectancy_r"],
            }
            for fid, r in by_flow.items()
        },
    }


def main() -> None:
    base_45d = latest_manifest("v0_baseline_45d")
    base_90d = latest_manifest("v0_baseline_90d")
    plat4_45d = latest_manifest("plateau/tp_pt_4_c190_f011_45d")
    plat4_90d = latest_manifest("plateau/tp_pt_4_c190_f011_90d")

    eff_by_id = {c.flow_id: c for c in resolve_effective_flow_configs()}
    applied_reports: dict[str, dict] = {}
    for fid in WINNERS:
        chk_45 = compare_manifests_programmatic(base_45d, plat4_45d, flows={fid})
        if not chk_45["all_gates_passed"]:
            raise RuntimeError(f"45d gate check failed for {fid}: {chk_45}")
        cur_c = eff_by_id.get(fid)
        already_synced = (
            cur_c is not None
            and all(getattr(cur_c, k) == v for k, v in UPDATES.items())
        )
        if already_synced:
            applied_reports[fid] = {"synced_layers": ["already_synced"]}
            print(f"  [ALREADY_SYNCED] {fid}", flush=True)
            continue
        res = apply_verified_flow_update(
            flow_id=fid,
            updates=UPDATES,
            baseline_manifest=base_90d,
            candidate_manifest=plat4_90d,
            require_ab_pass=True,
            hot_reload=False,
        )
        applied_reports[fid] = {
            "synced_layers": res.get("synced_layers"),
            "delta_net_r_90d": res.get("ab_gate", {}).get("delta_net_r") if isinstance(res.get("ab_gate"), dict) else None,
        }
        print(f"  [APPLIED] {fid}: layers={res.get('synced_layers')}", flush=True)

    ver_45d = verify_cli_parity(
        "45d",
        "2026-11-13 00:00",
        ROOT / "scratch" / "vector_mmap" / "xau_btc_45d",
        plat4_45d,
        base_45d,
    )
    print(
        f"  [PARITY 45D] exact_1_to_1={ver_45d['exact_1_to_1_with_scratch']} | "
        f"ALL_23 dNet={ver_45d['ALL_23']['delta_net_r']:+.2f}R "
        f"(PF {ver_45d['ALL_23']['base']['pf']:.2f}->{ver_45d['ALL_23']['cand']['pf']:.2f}, "
        f"WR {ver_45d['ALL_23']['base']['wr_pct']:.1f}%->{ver_45d['ALL_23']['cand']['wr_pct']:.1f}%, "
        f"dMDD={ver_45d['ALL_23']['delta_mdd_r']:+.2f}R)",
        flush=True,
    )

    ver_90d = verify_cli_parity(
        "90d",
        "2026-09-29 00:00",
        ROOT / "scratch" / "vector_mmap" / "xau_btc_90d",
        plat4_90d,
        base_90d,
    )
    print(
        f"  [PARITY 90D] exact_1_to_1={ver_90d['exact_1_to_1_with_scratch']} | "
        f"ALL_23 dNet={ver_90d['ALL_23']['delta_net_r']:+.2f}R "
        f"(PF {ver_90d['ALL_23']['base']['pf']:.2f}->{ver_90d['ALL_23']['cand']['pf']:.2f}, "
        f"WR {ver_90d['ALL_23']['base']['wr_pct']:.1f}%->{ver_90d['ALL_23']['cand']['wr_pct']:.1f}%, "
        f"dMDD={ver_90d['ALL_23']['delta_mdd_r']:+.2f}R)",
        flush=True,
    )

    final_out = {
        "winners": WINNERS,
        "params": UPDATES,
        "applied": applied_reports,
        "45d": ver_45d,
        "90d": ver_90d,
    }
    out_file = EXP_ROOT / "prod_apply_and_1to1_parity_report.json"
    out_file.write_text(json.dumps(final_out, indent=2, ensure_ascii=False), encoding="utf-8")
    print(f"Saved report -> {out_file}", flush=True)


if __name__ == "__main__":
    main()

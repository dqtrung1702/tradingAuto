from __future__ import annotations

from dataclasses import asdict
import json
from pathlib import Path
import sys
from typing import Any

ROOT = Path(__file__).resolve().parents[2]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from app.experimental_flows import (
    DEFAULT_BTC_FLOWS,
    FLOWS_SEED_CONFIG_PATH,
    read_db_flow_overrides_readonly,
    resolve_effective_flow_configs,
)
from app.paper_store import PaperStore
from tools.radartrading_ops import (
    apply_verified_flow_update,
    check_open_positions_for_flow,
    get_flows_roster_ssot,
)

BTC_IDS = ("B1", "B2", "B3", "B4", "B5", "B6", "B7", "B8", "B9", "B10", "B11")
OP_KEYS = {"live_mode", "initial_balance", "enabled", "db_path", "name"}
P1_1Y = ROOT / "scratch" / "btc_research" / "phase1_manifests" / "full1y"


def main() -> int:
    open_by_flow = {fid: check_open_positions_for_flow(fid, root_dir=ROOT) for fid in BTC_IDS}
    modified_ids = {"B1", "B2", "B3", "B5", "B6", "B8", "B10"}
    for fid in modified_ids:
        if open_by_flow[fid]:
            raise RuntimeError(f"Open position detected on modified flow {fid}: {open_by_flow[fid]}")
    print(
        f"[Sync] Verified 0 open positions on all 7 modified flows {sorted(modified_ids)}; open unchanged flows: "
        f"{ {k: len(v) for k, v in open_by_flow.items() if v} }",
        flush=True,
    )

    verified_jobs: list[tuple[str, dict[str, Any], Path | None, Path | None, bool]] = [
        (
            "B1",
            {
                "timeframe_preset": "5m_1h_4h",
                "trigger_tf": "5min",
                "setup_tf": "1h",
                "macro_tf": "4h",
            },
            None,
            None,
            False,
        ),
        (
            "B2",
            {"trigger_tf": "15min", "setup_tf": "1h", "macro_tf": "4h"},
            P1_1Y / "B2_effective.json",
            P1_1Y / "B2_seed_15m1h4h.json",
            True,
        ),
        (
            "B3",
            {
                "name": "BTC B3: OB Breaker (5m/15m/1h)",
                "trigger_tf": "5min",
                "setup_tf": "15min",
                "macro_tf": "1h",
            },
            P1_1Y / "B3_effective.json",
            P1_1Y / "B3_5m15m1h.json",
            True,
        ),
        (
            "B4",
            {"enabled": True},
            None,
            None,
            False,
        ),
        (
            "B5",
            {"trigger_tf": "15min", "setup_tf": "1h", "macro_tf": "4h"},
            P1_1Y / "B5_effective.json",
            P1_1Y / "B5_seed_15m1h4h.json",
            True,
        ),
        (
            "B6",
            {"trigger_tf": "15min", "setup_tf": "1h", "macro_tf": "4h"},
            None,
            None,
            False,
        ),
        (
            "B7",
            {"enabled": True},
            None,
            None,
            False,
        ),
        (
            "B8",
            {
                "name": "BTC B8: Liquidity SFP Scalp (3m/9m/1h · 24/7)",
                "trigger_tf": "3min",
                "setup_tf": "9min",
                "macro_tf": "1h",
            },
            P1_1Y / "B8_effective.json",
            P1_1Y / "B8_3m9m1h.json",
            True,
        ),
        (
            "B9",
            {"enabled": True},
            None,
            None,
            False,
        ),
        (
            "B10",
            {"min_opposing_htf_ob_room_r": 1.0},
            P1_1Y / "B10_effective.json",
            P1_1Y / "B10_code_ob10.json",
            True,
        ),
        (
            "B11",
            {"enabled": True},
            None,
            None,
            False,
        ),
    ]

    results: dict[str, Any] = {}
    for fid, upd, base_m, cand_m, req_ab in verified_jobs:
        if open_by_flow[fid]:
            eff_cur = next(
                c
                for c in resolve_effective_flow_configs(
                    db_path=ROOT / "data" / "paper_trading.sqlite3",
                    root_dir=ROOT,
                )
                if c.flow_id == fid
            )
            seed_obj = json.loads(FLOWS_SEED_CONFIG_PATH.read_text(encoding="utf-8"))
            seed_obj[fid] = asdict(eff_cur)
            tmp_seed = FLOWS_SEED_CONFIG_PATH.with_suffix(".tmp")
            tmp_seed.write_text(json.dumps(seed_obj, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
            tmp_seed.replace(FLOWS_SEED_CONFIG_PATH)
            results[fid] = {
                "ok": True,
                "synced_layers": ["configs/flows_seed.json (SQLite untouched due to active open position)"],
                "hot_reload": "skipped_open_position",
                "ab_passed": None,
            }
            print(f"  [Seed-Only {fid:3s}] untouched SQLite/live runner (open position active)", flush=True)
            continue
        res = apply_verified_flow_update(
            fid,
            upd,
            baseline_manifest=base_m,
            candidate_manifest=cand_m,
            require_ab_pass=req_ab,
            root_dir=ROOT,
            hot_reload=True,
        )
        results[fid] = {
            "ok": res["ok"],
            "synced_layers": res["synced_layers"],
            "hot_reload": res["hot_reload"]["status"],
            "ab_passed": None if res["ab_verification"] is None else res["ab_verification"]["all_gates_passed"],
        }
        print(
            f"  [Applied {fid:3s}] ab_gate={results[fid]['ab_passed']} layers={res['synced_layers']} hot_reload={res['hot_reload']['status']}",
            flush=True,
        )

    code_map = {c.flow_id: asdict(c) for c in DEFAULT_BTC_FLOWS}
    seed_map = json.loads(FLOWS_SEED_CONFIG_PATH.read_text(encoding="utf-8"))
    db_path = ROOT / "data" / "paper_trading.sqlite3"
    db_map = read_db_flow_overrides_readonly(db_path)
    eff_map = {c.flow_id: asdict(c) for c in resolve_effective_flow_configs(db_path=db_path, root_dir=ROOT) if c.symbol == "BTCUSDc"}
    auto_state = PaperStore(db_path).get_auto_state("BTCUSDc")

    diffs: dict[str, Any] = {}
    for fid in BTC_IDS:
        c_cfg = code_map[fid]
        s_cfg = seed_map[fid]
        d_cfg = db_map[fid]
        e_cfg = eff_map[fid]
        strat_diffs = {}
        for k, cv in c_cfg.items():
            if k in OP_KEYS:
                continue
            sv = s_cfg.get(k)
            dv = d_cfg.get(k)
            ev = e_cfg.get(k)
            if not (cv == sv == dv == ev):
                strat_diffs[k] = {"code": cv, "seed": sv, "sqlite": dv, "effective": ev}
        full_seed_vs_db = {
            k: {"seed": s_cfg.get(k), "effective": e_cfg.get(k), "sqlite": d_cfg.get(k)}
            for k in set(s_cfg) | set(e_cfg)
            if s_cfg.get(k) != e_cfg.get(k) or (not open_by_flow[fid] and s_cfg.get(k) != d_cfg.get(k))
        }
        if strat_diffs or full_seed_vs_db or c_cfg["name"] != s_cfg.get("name") or c_cfg["name"] != d_cfg.get("name"):
            diffs[fid] = {
                "strat_diffs": strat_diffs,
                "seed_vs_db": full_seed_vs_db,
                "names": {"code": c_cfg["name"], "seed": s_cfg.get("name"), "sqlite": d_cfg.get("name")},
            }

    b1_auto_parity = {
        "timeframe_preset": auto_state.timeframe_preset,
        "trigger_tf": auto_state.trigger_tf,
        "setup_tf": auto_state.setup_tf,
        "macro_tf": auto_state.macro_tf,
        "l1_live_mode": auto_state.l1_live_mode,
    }
    print(f"[Verify] Strategy/Seed/DB diffs across B1..B11: {len(diffs)}", flush=True)
    if diffs:
        print(json.dumps(diffs, indent=2, ensure_ascii=False))
        return 2
    if (
        auto_state.trigger_tf != "5min"
        or auto_state.setup_tf != "1h"
        or auto_state.macro_tf != "4h"
    ):
        print(f"[Verify] AutoState mismatch: {b1_auto_parity}")
        return 3

    roster = get_flows_roster_ssot(root_dir=ROOT)
    print(f"[Verify] AutoState BTCUSDc: {b1_auto_parity}", flush=True)
    for fid in BTC_IDS:
        fl = roster["flows"][fid]
        ec = fl["effective_config"]
        print(
            f"  [SSOT {fid:3s}] mode={fl['effective_mode']} live={ec['live_mode']} tfs={ec['trigger_tf']}/{ec['setup_tf']}/{ec['macro_tf']} name={ec['name']}",
            flush=True,
        )
    out_p = ROOT / "scratch" / "btc_research" / "ssot_sync_receipt.json"
    out_p.write_text(
        json.dumps({"applied": results, "b1_auto_state": b1_auto_parity, "diffs": diffs}, indent=2, ensure_ascii=False),
        encoding="utf-8",
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

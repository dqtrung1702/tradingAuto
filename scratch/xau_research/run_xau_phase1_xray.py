from __future__ import annotations

from collections import Counter
from concurrent.futures import ProcessPoolExecutor, as_completed
from dataclasses import replace
import json
from pathlib import Path
import sys
from typing import Any

import pandas as pd

ROOT = Path(__file__).resolve().parents[2]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))
if str(ROOT / "scratch" / "xau_research") not in sys.path:
    sys.path.insert(0, str(ROOT / "scratch" / "xau_research"))

from app.experimental_flows import DEFAULT_EXPERIMENTAL_FLOWS, ExperimentalFlowConfig, resolve_effective_flow_configs
import xau_engine as xe

XAU_FLOWS = ("X1", "X2", "X3", "X4", "X5", "X6", "X7", "X8", "X9", "X10")


def _session_bucket(hr: int) -> str:
    if hr < 6:
        return "asia_00_06"
    if hr < 13:
        return "london_06_13"
    if hr < 20:
        return "ny_13_20"
    return "late_20_24"


def _worker_eval_multiwindow(args: tuple[str, ExperimentalFlowConfig, str, str]) -> dict[str, Any]:
    label, cfg, mmap_aug15_str, mmap_17m_str = args
    xe.install_memoizer()

    f_aug, s_aug, nw_aug = xe.attach_xau_env(Path(mmap_aug15_str))
    trs_aug = xe.dispatch_xau_cfg(cfg, f_aug, s_aug, nw_aug, xe.W_AUG15)
    aug_manifest_path = xe.OUT_ROOT / "phase1_manifests" / "aug15" / f"{label}.json"
    xe.save_light_manifest(aug_manifest_path, xe.W_AUG15, cfg, trs_aug, xe.W_END)

    f_17m, s_17m, nw_17m = xe.attach_xau_env(Path(mmap_17m_str))
    trs_17m = xe.dispatch_xau_cfg(cfg, f_17m, s_17m, nw_17m, xe.W_17M)
    m17_manifest_path = xe.OUT_ROOT / "phase1_manifests" / "full17m" / f"{label}.json"
    xe.save_light_manifest(m17_manifest_path, xe.W_17M, cfg, trs_17m, xe.W_END)
    m1y_manifest_path = xe.OUT_ROOT / "phase1_manifests" / "full1y" / f"{label}.json"
    xe.save_light_manifest(m1y_manifest_path, xe.W_1Y, cfg, trs_17m, xe.W_END)

    sess_aug: dict[str, list[float]] = {"asia_00_06": [], "london_06_13": [], "ny_13_20": [], "late_20_24": []}
    sess_1y: dict[str, list[float]] = {"asia_00_06": [], "london_06_13": [], "ny_13_20": [], "late_20_24": []}
    note_cnt: Counter[str] = Counter()
    for t in trs_aug:
        if t.outcome != "OPEN":
            sess_aug[_session_bucket(int(t.entry_utc.hour))].append(float(t.r_mult))
            note_cnt[str(t.outcome)] += 1
    for t in trs_17m:
        if t.outcome != "OPEN" and t.entry_utc >= xe.W_1Y:
            sess_1y[_session_bucket(int(t.entry_utc.hour))].append(float(t.r_mult))

    def _fmt_sess(d: dict[str, list[float]]) -> dict[str, dict[str, Any]]:
        out: dict[str, dict[str, Any]] = {}
        for k, vals in d.items():
            out[k] = {"n": len(vals), "net_r": round(sum(vals), 2)}
        return out

    return {
        "label": label,
        "flow_id": cfg.flow_id,
        "poi_kind": cfg.poi_kind,
        "tfs": f"{cfg.trigger_tf}/{cfg.setup_tf}/{cfg.macro_tf}",
        "aug15_exact": xe.summarize_window(trs_aug, xe.W_AUG15, xe.W_END, s_aug),
        "recent_45d": xe.summarize_window(trs_aug, xe.W_45D, xe.W_END, s_aug),
        "full_1y_2026": xe.summarize_window(trs_17m, xe.W_1Y, xe.W_END, s_17m),
        "oos_h1_2026": xe.summarize_window(trs_17m, xe.W_1Y, xe.W_OOS26_END, s_17m),
        "oos_2025": xe.summarize_window(trs_17m, xe.W_17M, xe.W_OOS25_END, None),
        "full_17m": xe.summarize_window(trs_17m, xe.W_17M, xe.W_END, s_17m),
        "sessions_aug15": _fmt_sess(sess_aug),
        "sessions_1y": _fmt_sess(sess_1y),
        "outcomes_aug15": dict(note_cnt),
        "aug15_trades_sig": [
            (t.flow_id, t.side, t.entry_utc.isoformat(), round(float(t.r_mult), 4), t.outcome)
            for t in trs_aug
        ],
    }


def main() -> int:
    cli_manifests = sorted((xe.OUT_ROOT / "baseline_aug15").glob("run_*.json"))
    if not cli_manifests:
        raise FileNotFoundError("Missing CLI baseline manifest in scratch/xau_research/baseline_aug15")
    cli_manifest_path = cli_manifests[-1]
    cli_payload = json.loads(cli_manifest_path.read_text(encoding="utf-8"))
    cli_trades = cli_payload.get("trades") or []

    print(f"[Phase1] Exporting MmapBundles (aug15 + 17m) for {xe.SYM}...", flush=True)
    mmap_aug15 = xe.export_xau_mmap(xe.W_AUG15, "p1_aug15")
    mmap_17m = xe.export_xau_mmap(xe.W_17M, "p1_17m")
    print(f"[Phase1] Exported: aug15={mmap_aug15.name}, 17m={mmap_17m.name}", flush=True)

    eff_map = {c.flow_id: c for c in resolve_effective_flow_configs() if c.flow_id in XAU_FLOWS}
    code_map = {c.flow_id: c for c in DEFAULT_EXPERIMENTAL_FLOWS if c.flow_id in XAU_FLOWS}

    jobs: list[tuple[str, ExperimentalFlowConfig, str, str]] = []
    for fid in XAU_FLOWS:
        jobs.append((f"{fid}_effective", eff_map[fid], str(mmap_aug15), str(mmap_17m)))

    x1_code_live = replace(code_map["X1"], live_mode=eff_map["X1"].live_mode)
    jobs.append(("X1_seed_5m1h4h", x1_code_live, str(mmap_aug15), str(mmap_17m)))
    jobs.append(("X1_15m1h4h", replace(x1_code_live, trigger_tf="15min"), str(mmap_aug15), str(mmap_17m)))
    jobs.append(("X1_15m1h3h", replace(x1_code_live, trigger_tf="15min", macro_tf="3h"), str(mmap_aug15), str(mmap_17m)))

    x6_code_live = replace(code_map["X6"], live_mode=eff_map["X6"].live_mode)
    jobs.append(("X6_seed_3m9m45m", x6_code_live, str(mmap_aug15), str(mmap_17m)))
    jobs.append(("X6_3m9m1h", replace(x6_code_live, macro_tf="1h"), str(mmap_aug15), str(mmap_17m)))

    jobs.append(("X5_code_sw3", replace(code_map["X5"], live_mode=eff_map["X5"].live_mode), str(mmap_aug15), str(mmap_17m)))
    jobs.append(("X7_code_disp04", replace(code_map["X7"], live_mode=eff_map["X7"].live_mode), str(mmap_aug15), str(mmap_17m)))

    results: dict[str, dict[str, Any]] = {}
    with ProcessPoolExecutor(max_workers=4) as pool:
        futs = {pool.submit(_worker_eval_multiwindow, j): j[0] for j in jobs}
        for fut in as_completed(futs):
            lbl = futs[fut]
            res = fut.result()
            results[lbl] = res
            a = res["aug15_exact"]
            y = res["full_1y_2026"]
            o25 = res["oos_2025"]
            m17 = res["full_17m"]
            print(
                f"  [{lbl:18s}] ({res['tfs']:13s}) | "
                f"Aug15: n={a['n']:3d} Net={a['net_r']:+6.2f}R PF={a['pf']:4.2f} WR={a['wr_pct']:4.1f}% DD={a['mdd_r']:4.2f}R ({a['sl_drift_status']}) | "
                f"1Y26: n={y['n']:3d} Net={y['net_r']:+6.2f}R PF={y['pf']:4.2f} DD={y['mdd_r']:4.2f}R | "
                f"OOS25: Net={o25['net_r']:+6.2f}R | 17M: Net={m17['net_r']:+6.2f}R PF={m17['pf']:4.2f}",
                flush=True,
            )

    parity_checks: dict[str, Any] = {}
    all_parity_ok = True
    for fid in XAU_FLOWS:
        cli_f = [
            (t["flow_id"], t["side"], pd.Timestamp(t["entry_utc"]).isoformat(), round(float(t["r_mult"]), 4), t["outcome"])
            for t in cli_trades
            if str(t["flow_id"]).upper() == fid
        ]
        mmap_f = results[f"{fid}_effective"]["aug15_trades_sig"]
        ok = cli_f == mmap_f
        parity_checks[fid] = {"cli_n": len(cli_f), "mmap_n": len(mmap_f), "exact_1to1_match": ok}
        if not ok:
            all_parity_ok = False
            print(f"  [!] PARITY MISMATCH on {fid}: cli={len(cli_f)} vs mmap={len(mmap_f)}", flush=True)

    print(f"[Phase1] 1:1 CLI vs MmapBundle Parity across all 10 XAU flows: {all_parity_ok}", flush=True)

    out_report = {
        "cli_manifest": str(cli_manifest_path),
        "all_parity_ok": all_parity_ok,
        "parity_checks": parity_checks,
        "results": {k: {kk: vv for kk, vv in v.items() if kk != "aug15_trades_sig"} for k, v in sorted(results.items())},
    }
    xe.atomic_write_json(xe.OUT_ROOT / "phase1_xray_report.json", out_report)
    if not all_parity_ok:
        return 2
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
